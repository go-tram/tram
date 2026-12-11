// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"
)

func TestCountsOfALine(t *testing.T) {
	t.Parallel()

	text := `# TYPE tram_node_records_total counter
tram_node_records_total{kind="source",node="otlp",signal="logs",line="obs.logs"} 10
tram_node_records_total{kind="source",node="otlp",signal="traces",line="obs.logs"} 5
tram_node_records_total{kind="sink",node="out",signal="logs",line="obs.logs"} 7
tram_node_records_total{kind="source",node="otlp",signal="logs",line="obs.other"} 99
# TYPE tram_node_records_out_total counter
tram_node_records_out_total{kind="source",node="otlp",signal="logs",line="obs.logs"} 12
# TYPE tram_node_duration_seconds histogram
tram_node_duration_seconds_bucket{kind="sink",node="out",outcome="ok",line="obs.logs",le="+Inf"} 4
tram_node_duration_seconds_sum{kind="sink",node="out",outcome="ok",line="obs.logs"} 0.1
tram_node_duration_seconds_count{kind="sink",node="out",outcome="ok",line="obs.logs"} 4
tram_node_duration_seconds_bucket{kind="sink",node="out",outcome="error",line="obs.logs",le="+Inf"} 1
tram_node_duration_seconds_sum{kind="sink",node="out",outcome="error",line="obs.logs"} 0.5
tram_node_duration_seconds_count{kind="sink",node="out",outcome="error",line="obs.logs"} 1
tram_node_duration_seconds_bucket{kind="sink",node="out",outcome="cancelled",line="obs.logs",le="+Inf"} 2
tram_node_duration_seconds_sum{kind="sink",node="out",outcome="cancelled",line="obs.logs"} 0.2
tram_node_duration_seconds_count{kind="sink",node="out",outcome="cancelled",line="obs.logs"} 2
`
	got, err := ui.CountsOf(text, "obs.logs")
	require.NoError(t, err)
	assert.Equal(t, map[string]map[string]float64{
		"otlp": {"in": 15, "out": 12},
		"out":  {"in": 7, "events": 7, "failed": 1},
	}, got)
}
