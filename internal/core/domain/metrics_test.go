// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/core/domain"
)

func TestNodeMetricsDefaults(t *testing.T) {
	t.Parallel()

	var unset domain.NodeMetrics
	assert.True(t, unset.Enabled(domain.KindSource))
	assert.False(t, unset.Enabled(domain.KindStage))
	assert.True(t, unset.Enabled(domain.KindSink))
	assert.True(t, domain.MetricsSpec{}.RequestSizeEnabled())

	set := domain.NodeMetrics{Source: new(false), Stages: new(true), Sinks: new(false)}
	assert.False(t, set.Enabled(domain.KindSource))
	assert.True(t, set.Enabled(domain.KindStage))
	assert.False(t, set.Enabled(domain.KindSink))
	assert.False(t, domain.MetricsSpec{RequestSize: new(false)}.RequestSizeEnabled())
}

func TestMetricsSpecEqualComparesEffectiveSettings(t *testing.T) {
	t.Parallel()

	defaults := domain.MetricsSpec{}
	explicitDefaults := domain.MetricsSpec{
		Records:     domain.NodeMetrics{Source: new(true), Stages: new(false), Sinks: new(true)},
		Duration:    domain.NodeMetrics{Source: new(true), Stages: new(false), Sinks: new(true)},
		RequestSize: new(true),
	}
	assert.True(t, defaults.Equal(explicitDefaults), "an unset field equals its default")

	for name, changed := range map[string]domain.MetricsSpec{
		"records":      {Records: domain.NodeMetrics{Stages: new(true)}},
		"duration":     {Duration: domain.NodeMetrics{Sinks: new(false)}},
		"request size": {RequestSize: new(false)},
	} {
		assert.False(t, defaults.Equal(changed), name)
	}
}

func TestLineSpecEqualComparesMetrics(t *testing.T) {
	t.Parallel()

	a := domain.LineSpec{Name: "s", Source: domain.SourceSpec{Name: "src", Type: "otlp"}}
	b := a
	b.Metrics.Duration.Stages = new(true)
	assert.False(t, a.Equal(b), "a change of the metrics is a change of the line")
}

func TestBytesDefaultToSinksOnly(t *testing.T) {
	t.Parallel()

	var unset domain.MetricsSpec
	assert.False(t, unset.BytesEnabled(domain.KindSource), "tram.source.request.size has the sizes of sources")
	assert.False(t, unset.BytesEnabled(domain.KindStage))
	assert.True(t, unset.BytesEnabled(domain.KindSink))

	set := domain.MetricsSpec{Bytes: domain.NodeMetrics{Source: new(true), Sinks: new(false)}}
	assert.True(t, set.BytesEnabled(domain.KindSource))
	assert.False(t, set.BytesEnabled(domain.KindSink))
}

func TestMetricsSpecEqualComparesBytesAndLabels(t *testing.T) {
	t.Parallel()

	assert.True(t, domain.MetricsSpec{}.Equal(domain.MetricsSpec{Bytes: domain.NodeMetrics{Sinks: new(true)}}),
		"an unset field equals its default")
	assert.False(t, domain.MetricsSpec{}.Equal(domain.MetricsSpec{Bytes: domain.NodeMetrics{Source: new(true)}}))
	assert.True(t, domain.MetricsSpec{}.Equal(domain.MetricsSpec{Labels: map[string]string{}}),
		"no labels and empty labels are the same")
	assert.False(t, domain.MetricsSpec{Labels: map[string]string{"router_id": "r1"}}.Equal(
		domain.MetricsSpec{Labels: map[string]string{"router_id": "r2"}}))
}

func TestValidateMetricLabels(t *testing.T) {
	t.Parallel()

	tooMany := map[string]string{}
	for i := range domain.MaxMetricLabels + 1 {
		tooMany[string(rune('a'+i))] = "x"
	}
	assert.NoError(t, domain.ValidateMetricLabels(nil))
	assert.NoError(t, domain.ValidateMetricLabels(map[string]string{"router_id": "r1", "_x": "", "A9": "y"}))
	for _, labels := range []map[string]string{
		{"op": "x"}, {"9a": "x"}, {"a-b": "x"}, {"__a": "x"}, {"": "x"}, {"a": string(make([]byte, 257))}, tooMany,
	} {
		assert.ErrorIs(t, domain.ValidateMetricLabels(labels), domain.ErrInvalidMetricLabels, "%v", labels)
	}
}

func TestMetricGroups(t *testing.T) {
	t.Parallel()

	groups := domain.MetricGroups{"outcomes": true, "markers": false}
	require.NoError(t, groups.Check(domain.ComponentMetrics{"markers": true}))
	require.NoError(t, groups.Check(nil))

	err := groups.Check(domain.ComponentMetrics{"marker": true})
	require.ErrorIs(t, err, domain.ErrInvalidMetricGroups)
	require.ErrorContains(t, err, `"marker", the component has markers, outcomes`)

	err = domain.MetricGroups{}.Check(domain.ComponentMetrics{"markers": true})
	require.ErrorIs(t, err, domain.ErrInvalidMetricGroups)
	require.ErrorContains(t, err, "has no metrics of its own")

	assert.True(t, groups.Enabled(nil, "outcomes"), "default on")
	assert.False(t, groups.Enabled(nil, "markers"), "default off")
	assert.False(t, groups.Enabled(domain.ComponentMetrics{"outcomes": false}, "outcomes"))
	assert.True(t, groups.Enabled(domain.ComponentMetrics{"markers": true}, "markers"))
}

func TestStageSpecEqualComparesMetrics(t *testing.T) {
	t.Parallel()

	a := domain.StageSpec{Name: "s", Type: "sequence"}
	b := a
	b.Metrics = domain.ComponentMetrics{"markers": true}
	assert.False(t, a.Equal(b))
	assert.True(
		t,
		b.Equal(domain.StageSpec{Name: "s", Type: "sequence", Metrics: domain.ComponentMetrics{"markers": true}}),
	)
}
