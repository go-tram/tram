// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain_test

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"

	"github.com/go-tram/tram/internal/core/domain"
)

func TestDataPointsYieldsEveryType(t *testing.T) {
	t.Parallel()

	for name, m := range metricsOfEveryType() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			want := dataPoints(m)
			require.NotEmpty(t, want)
			got := slices.Collect(domain.DataPoints(m))
			require.Len(t, got, len(want))
			for i := range want {
				assert.Same(t, want[i], got[i], "data point %d", i)
				assert.NotEmpty(t, got[i].GetAttributes(), "data point %d", i)
			}
		})
	}
}

func TestDataPointsStopsWhenAsked(t *testing.T) {
	t.Parallel()

	for name, m := range metricsOfEveryType() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			seen := 0
			for range domain.DataPoints(m) {
				seen++
				break
			}
			assert.Equal(t, 1, seen)
		})
	}
}

func TestDataPointsOfAMetricWithoutData(t *testing.T) {
	t.Parallel()

	for name, m := range map[string]*metricspb.Metric{
		"nil":     nil,
		"no data": {Name: "empty"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			assert.Empty(t, slices.Collect(domain.DataPoints(m)))
		})
	}
}
