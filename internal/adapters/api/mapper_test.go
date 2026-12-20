// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package api_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/api"
	"github.com/go-tram/tram/internal/core/domain"
	v1 "github.com/go-tram/tram/pkg/gen/go/tram/v1"
)

func TestMapperMapsMetrics(t *testing.T) {
	t.Parallel()

	line := &v1.Line{
		Name:   "s",
		Source: &v1.Source{Name: "in", Type: "otlp"},
		Metrics: &v1.Metrics{
			Records:     &v1.NodeMetrics{Stages: new(true)},
			Duration:    &v1.NodeMetrics{Sinks: new(false)},
			RequestSize: new(false),
			Bytes:       &v1.NodeMetrics{Source: new(true)},
			Labels:      map[string]string{"router_id": "r1"},
		},
	}

	spec := api.PBLineToLineSpec(line)
	assert.Equal(t, domain.MetricsSpec{
		Records:     domain.NodeMetrics{Stages: new(true)},
		Duration:    domain.NodeMetrics{Sinks: new(false)},
		RequestSize: new(false),
		Bytes:       domain.NodeMetrics{Source: new(true)},
		Labels:      map[string]string{"router_id": "r1"},
	}, spec.Metrics)
	assert.True(t, proto.Equal(line.GetMetrics(), api.LineSpecToPBLine(spec).GetMetrics()),
		"a response shows the metrics the line sets")
}

func TestMapperLeavesOutDefaultMetrics(t *testing.T) {
	t.Parallel()

	spec := api.PBLineToLineSpec(&v1.Line{Name: "s", Source: &v1.Source{Name: "in", Type: "otlp"}})
	assert.Equal(t, domain.MetricsSpec{}, spec.Metrics)
	assert.Nil(t, api.LineSpecToPBLine(spec).GetMetrics())
}

func TestMapperMapsSuspended(t *testing.T) {
	t.Parallel()

	line := &v1.Line{
		Name:      "s",
		Source:    &v1.Source{Name: "in", Type: "otlp"},
		Suspended: new(true),
	}

	spec := api.PBLineToLineSpec(line)
	assert.True(t, spec.Suspended)
	assert.True(t, api.LineSpecToPBLine(spec).GetSuspended(),
		"a response shows the line as suspended")

	spec = api.PBLineToLineSpec(&v1.Line{Name: "s", Source: &v1.Source{Name: "in", Type: "otlp"}})
	assert.False(t, spec.Suspended)
	assert.False(t, api.LineSpecToPBLine(spec).GetSuspended())
}

func TestMapperMapsComponentMetrics(t *testing.T) {
	t.Parallel()

	line := &v1.Line{
		Name:   "s",
		Source: &v1.Source{Name: "in", Type: "otlp"},
		Stages: []*v1.Stage{{Name: "seq", Type: "sequence", From: "in", Metrics: map[string]bool{"markers": true}}},
		Sinks:  []*v1.Sink{{Name: "out", Type: "noop", From: "seq"}},
	}

	spec := api.PBLineToLineSpec(line)
	assert.Equal(t, domain.ComponentMetrics{"markers": true}, spec.Stages[0].Metrics)
	assert.Empty(t, spec.Sinks[0].Metrics)
	assert.Equal(t, map[string]bool{"markers": true}, api.LineSpecToPBLine(spec).GetStages()[0].GetMetrics(),
		"a response shows the metrics the stage sets")
}
