// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sink_test

import (
	"log/slog"

	"github.com/go-tram/tram/internal/adapters/sink"

	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/core/domain"
)

func TestFactoryUnknownType(t *testing.T) {
	t.Parallel()

	_, err := sink.NewFactory(slog.New(slog.DiscardHandler)).
		New(domain.SinkSpec{Name: "s", Type: "unknown"}, domain.LineContext{Name: "line"})
	require.ErrorIs(t, err, domain.ErrInvalidSinkType)
	assert.ErrorContains(t, err, `"unknown"`)
}

func TestFactoryOTLPSink(t *testing.T) {
	t.Parallel()

	factory := sink.NewFactory(slog.New(slog.DiscardHandler))
	spec := domain.SinkSpec{
		Name: "otlp-sink",
		From: "test-source",
		Type: "otlp",
		Spec: map[string]any{
			"url": "http://localhost:4318",
		},
	}

	sink, err := factory.New(spec, domain.LineContext{Name: "line"})
	require.NoError(t, err)
	assert.NotNil(t, sink)
	assert.Equal(t, "otlp-sink", sink.Name())
	assert.Equal(t, "test-source", sink.From())
	assert.NoError(t, sink.Stop())
}

// Only sinks that keep objects or claim checks in object storage have metrics
// of their own; the factory refuses any other group before it builds a sink.
func TestFactoryRefusesUnknownMetricGroups(t *testing.T) {
	t.Parallel()

	factory := sink.NewFactory(slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		spec domain.SinkSpec
		want string
	}{
		{domain.SinkSpec{Name: "s", Type: "otlp", Metrics: domain.ComponentMetrics{"operations": true}},
			"no metrics of its own"},
		{domain.SinkSpec{Name: "s", Type: "broker", Metrics: domain.ComponentMetrics{"markers": true}},
			"durations, operations, sizes"},
		{domain.SinkSpec{Name: "s", Type: "object_storage", Metrics: domain.ComponentMetrics{"lookups": true}},
			"durations, operations, sizes"},
	} {
		_, err := factory.New(tc.spec, domain.LineContext{Name: "line"})
		require.ErrorIs(t, err, domain.ErrInvalidMetricGroups, tc.spec.Type)
		require.ErrorContains(t, err, tc.want, tc.spec.Type)
		err = factory.Check(tc.spec)
		require.ErrorIs(t, err, domain.ErrInvalidMetricGroups, tc.spec.Type)
	}
}
