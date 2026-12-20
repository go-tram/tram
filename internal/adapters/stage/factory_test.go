// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package stage_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/adapters/stage/filter"
	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/adapters/stage/sequencecheck"
	"github.com/go-tram/tram/internal/adapters/stage/validation"
	"github.com/go-tram/tram/internal/core/domain"
)

func TestFactoryUnknownType(t *testing.T) {
	t.Parallel()

	logger := slog.Default()
	_, err := stage.NewFactory(logger).
		New(domain.StageSpec{Name: "s", Type: "unknown"}, domain.LineContext{Name: "line"})
	require.ErrorIs(t, err, domain.ErrInvalidStageType)
	assert.ErrorContains(t, err, `"unknown"`)
}

func TestFactoryDrivers(t *testing.T) {
	t.Parallel()

	logs := map[string]any{"logs": "true"}
	cases := []struct {
		name      string
		spec      domain.StageSpec
		expectErr string
	}{
		{
			name: "filter with cel",
			spec: domain.StageSpec{Type: filter.Type, Spec: map[string]any{"driver": "cel", "cel": logs}},
		},
		{
			name: "validation with cel",
			spec: domain.StageSpec{Type: validation.Type, Spec: map[string]any{
				"driver": "cel", "on_mismatch": "drop", "cel": logs,
			}},
		},
		{
			name:      "filter without driver",
			spec:      domain.StageSpec{Type: filter.Type, Spec: map[string]any{"cel": logs}},
			expectErr: "driver is required",
		},
		{
			name:      "filter with unknown driver",
			spec:      domain.StageSpec{Type: filter.Type, Spec: map[string]any{"driver": "opa", "opa": logs}},
			expectErr: `unknown driver "opa", available: cel`,
		},
		{
			name:      "filter without driver options",
			spec:      domain.StageSpec{Type: filter.Type, Spec: map[string]any{"driver": "cel"}},
			expectErr: `driver cel needs its options under "cel"`,
		},
		{
			name: "filter with options of another driver",
			spec: domain.StageSpec{Type: filter.Type, Spec: map[string]any{
				"driver": "cel", "cel": logs, "opa": logs,
			}},
			expectErr: `unknown field "opa"`,
		},
		{
			name: "filter with expressions outside the driver options",
			spec: domain.StageSpec{
				Type: filter.Type,
				Spec: map[string]any{"driver": "cel", "cel": logs, "logs": "true"},
			},
			expectErr: `unknown field "logs"`,
		},
		{
			name:      "validation without on_mismatch",
			spec:      domain.StageSpec{Type: validation.Type, Spec: map[string]any{"driver": "cel", "cel": logs}},
			expectErr: "OnMismatch",
		},
		{
			name: "validation with on_mismatch in the driver options",
			spec: domain.StageSpec{Type: validation.Type, Spec: map[string]any{
				"driver": "cel", "on_mismatch": "drop", "cel": map[string]any{"logs": "true", "on_mismatch": "drop"},
			}},
			expectErr: `unknown field "on_mismatch"`,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			_, err := stage.NewFactory(slog.Default()).New(c.spec, domain.LineContext{Name: "line"})
			if c.expectErr == "" {
				require.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, c.expectErr)
		})
	}
}

// A stage records the groups of its own metrics that are on: by default those
// of the sequence check, the others when the stage turns them on.
func TestFactoryTurnsMetricGroupsOnAndOff(t *testing.T) {
	t.Parallel()

	sequenceSpec := func(metrics domain.ComponentMetrics) domain.StageSpec {
		return domain.StageSpec{Name: "seq", Type: sequence.Type, Metrics: metrics, Spec: map[string]any{
			"key": map[string]any{"logs": "record.attributes.get_attr('tenant')"}, "burn_markers": true,
		}}
	}
	checkSpec := func(metrics domain.ComponentMetrics) domain.StageSpec {
		return domain.StageSpec{Name: "check", Type: sequencecheck.Type, Metrics: metrics, Spec: map[string]any{}}
	}
	cases := []struct {
		name string
		spec domain.StageSpec
		want []string
	}{
		{"sequence by default", sequenceSpec(nil), nil},
		{"sequence markers", sequenceSpec(domain.ComponentMetrics{sequence.GroupMarkers: true}),
			[]string{"tram.stage.sequence.burn_markers", "tram.stage.sequence.markers_queued"}},
		{"sequence check by default", checkSpec(nil),
			[]string{"tram.stage.sequence_check.numbers", "tram.stage.sequence_check.unsequenced",
				"tram.stage.sequence_check.epochs", "tram.stage.sequence_check.waiting"}},
		{"sequence check without waiting", checkSpec(domain.ComponentMetrics{sequencecheck.GroupWaiting: false}),
			[]string{"tram.stage.sequence_check.numbers", "tram.stage.sequence_check.unsequenced"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			s, err := stage.NewFactory(slog.New(slog.DiscardHandler),
				stage.WithMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))).
				New(tc.spec, domain.LineContext{Name: "line"})
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Stop() })

			var rm metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(t.Context(), &rm))
			var got []string
			for _, sm := range rm.ScopeMetrics {
				for _, m := range sm.Metrics {
					got = append(got, m.Name)
				}
			}
			assert.ElementsMatch(t, tc.want, got)
		})
	}
}

func TestFactoryRefusesUnknownMetricGroups(t *testing.T) {
	t.Parallel()

	factory := stage.NewFactory(slog.New(slog.DiscardHandler))
	_, err := factory.New(domain.StageSpec{Name: "f", Type: filter.Type, Metrics: domain.ComponentMetrics{"x": true},
		Spec: map[string]any{"driver": "cel", "cel": map[string]any{"logs": "true"}}}, domain.LineContext{Name: "line"})
	require.ErrorIs(t, err, domain.ErrInvalidMetricGroups)

	_, err = factory.New(domain.StageSpec{Name: "c", Type: sequencecheck.Type,
		Metrics: domain.ComponentMetrics{"markers": true}, Spec: map[string]any{}}, domain.LineContext{Name: "line"})
	require.ErrorIs(t, err, domain.ErrInvalidMetricGroups)
	assert.ErrorContains(t, err, "outcomes, waiting")
}
