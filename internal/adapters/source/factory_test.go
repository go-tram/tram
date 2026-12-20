// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package source_test

import (
	"log/slog"

	"github.com/go-tram/tram/internal/adapters/source"

	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/core/domain"
)

func TestFactoryUnknownType(t *testing.T) {
	t.Parallel()

	_, err := source.NewFactory(slog.New(slog.DiscardHandler)).
		New(domain.SourceSpec{Name: "s", Type: "unknown"}, domain.LineContext{Name: "line"})
	require.ErrorIs(t, err, domain.ErrInvalidSourceType)
	assert.ErrorContains(t, err, `"unknown"`)
}

// Only the broker source, for its claim check, has metrics of its own; the
// factory refuses any other group before it builds a source.
func TestFactoryRefusesUnknownMetricGroups(t *testing.T) {
	t.Parallel()

	factory := source.NewFactory(slog.New(slog.DiscardHandler))
	for _, tc := range []struct {
		spec domain.SourceSpec
		want string
	}{
		{domain.SourceSpec{Name: "s", Type: "otlp", Metrics: domain.ComponentMetrics{"operations": true}},
			"no metrics of its own"},
		{domain.SourceSpec{Name: "s", Type: "broker", Metrics: domain.ComponentMetrics{"markers": true}},
			"durations, operations, sizes"},
	} {
		_, err := factory.New(tc.spec, domain.LineContext{Name: "line"})
		require.ErrorIs(t, err, domain.ErrInvalidMetricGroups, tc.spec.Type)
		require.ErrorContains(t, err, tc.want, tc.spec.Type)
		err = factory.Check(tc.spec)
		require.ErrorIs(t, err, domain.ErrInvalidMetricGroups, tc.spec.Type)
	}
}
