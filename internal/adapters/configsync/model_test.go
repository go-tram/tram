// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package configsync_test

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/configsync"
	"github.com/go-tram/tram/internal/core/domain"
)

func TestLineFileMapsMetrics(t *testing.T) {
	t.Parallel()

	var line configsync.Line
	require.NoError(t, json.Unmarshal([]byte(`{"line": {
		"name": "s",
		"source": {"name": "in", "type": "otlp"},
		"sinks": [{"name": "out", "type": "nats", "from": "in"}],
		"metrics": {
			"records": {"stages": true},
			"duration": {"source": false},
			"request_size": false,
			"bytes": {"source": true},
			"labels": {"router_id": "r1"}
		}
	}}`), &line))

	want := domain.MetricsSpec{
		Records:     domain.NodeMetrics{Stages: new(true)},
		Duration:    domain.NodeMetrics{Source: new(false)},
		RequestSize: new(false),
		Bytes:       domain.NodeMetrics{Source: new(true)},
		Labels:      map[string]string{"router_id": "r1"},
	}
	assert.Equal(t, want, line.AsDomain().Metrics)
	assert.Equal(t, line.Line.Metrics, configsync.LineFromDomain(*line.AsDomain()).Line.Metrics,
		"writing the line back keeps its metrics")
}

func TestLineFileLeavesOutDefaultMetrics(t *testing.T) {
	t.Parallel()

	written, err := json.Marshal(configsync.LineFromDomain(domain.LineSpec{
		Name:   "s",
		Source: domain.SourceSpec{Name: "in", Type: "otlp"},
	}))
	require.NoError(t, err)

	assert.NotContains(t, string(written), "metrics", "a line with the defaults writes no metrics")
}

func TestLineFileMapsSuspended(t *testing.T) {
	t.Parallel()

	var line configsync.Line
	require.NoError(t, json.Unmarshal([]byte(`{"line": {
		"name": "s",
		"suspended": true,
		"source": {"name": "in", "type": "otlp"},
		"sinks": [{"name": "out", "type": "nats", "from": "in"}]
	}}`), &line))

	spec := line.AsDomain()
	assert.True(t, spec.Suspended)
	assert.True(t, configsync.LineFromDomain(*spec).Line.Suspended != nil &&
		*configsync.LineFromDomain(*spec).Line.Suspended,
		"writing the line back keeps suspended")

	written, err := json.Marshal(configsync.LineFromDomain(domain.LineSpec{
		Name:   "s",
		Source: domain.SourceSpec{Name: "in", Type: "otlp"},
	}))
	require.NoError(t, err)
	assert.NotContains(t, string(written), "suspended", "a running line writes no suspended field")
}

func TestLineFileMapsComponentMetrics(t *testing.T) {
	t.Parallel()

	var line configsync.Line
	require.NoError(t, json.Unmarshal([]byte(`{"line": {
		"name": "s",
		"source": {"name": "in", "type": "otlp"},
		"stages": [{"name": "check", "type": "sequence_check", "from": "in", "metrics": {"waiting": false}}],
		"sinks": [{"name": "out", "type": "nats", "from": "check"}]
	}}`), &line))

	assert.Equal(t, domain.ComponentMetrics{"waiting": false}, line.AsDomain().Stages[0].Metrics)
	assert.Equal(t, line.Line.Stages, configsync.LineFromDomain(*line.AsDomain()).Line.Stages,
		"writing the line back keeps the metrics of its stages")
}
