// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package metrics is the naming contract of TRAM's metrics. Two layers
// record them: the core measures every node of a line from outside, and
// components measure what only they see inside, like the lookup outcomes
// of the value map stage. Both build their metric names, attribute keys and
// kind values from here, so their series fit together on one dashboard.
//
// The name schema is
//
//	tram.<kind>[.<component type>].<metric>
//
// like tram.node.duration or tram.stage.value_map.mapped. Name builds it
// from the prefix and its parts. An OpenTelemetry reader spells the parts
// with underscores, tram_node_records_total.
package metrics

import (
	"maps"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/go-tram/tram/internal/core/domain"
)

// Prefix is the namespace every metric name starts with.
const Prefix = "tram"

// Keys of the attributes every layer may attach to its metrics. The core
// uses Line, Node, Kind and Signal on all of them; Outcome, Encoding and
// Body are specific to a metric, and components use Line, Node and Signal.
const (
	LabelLine     = "line"
	LabelNode     = "node"
	LabelKind     = "kind"
	LabelSignal   = "signal"
	LabelOutcome  = "outcome"
	LabelEncoding = "encoding"
	LabelBody     = "body"
	LabelOp       = "op"
	LabelUse      = "use"
)

// Values of the kind attribute: the kind of node the metric is about, bound
// to domain.NodeKind so they cannot differ from it.
const (
	KindSource = string(domain.KindSource)
	KindStage  = string(domain.KindStage)
	KindSink   = string(domain.KindSink)
)

// Name builds a metric name from the prefix and parts:
// Name("node", "records") is "tram.node.records".
func Name(parts ...string) string {
	return strings.Join(append([]string{Prefix}, parts...), ".")
}

// NodeLabels returns the labels of a node's metrics: its line and its name,
// the labels the line adds to its metrics, then extra.
func NodeLabels(line domain.LineContext, node string, extra ...attribute.KeyValue) []attribute.KeyValue {
	labels := make([]attribute.KeyValue, 0, 2+len(line.Metrics.Labels)+len(extra))
	labels = append(labels, attribute.String(LabelLine, line.Name), attribute.String(LabelNode, node))
	for _, name := range slices.Sorted(maps.Keys(line.Metrics.Labels)) {
		labels = append(labels, attribute.String(name, line.Metrics.Labels[name]))
	}
	return append(labels, extra...)
}

// WithNode is NodeLabels as the option of a measurement, for Add, Record and
// Observe. Build it once per series: it sorts the labels into a set.
func WithNode(line domain.LineContext, node string, extra ...attribute.KeyValue) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(NodeLabels(line, node, extra...)...))
}

// Groups hands out the meters of a component's metric groups: the provider's
// for a group that is on, one that records nothing for a group that is off.
// The component builds its instruments the same either way.
type Groups struct {
	provider metric.MeterProvider
	scope    string
	groups   domain.MetricGroups
	set      domain.ComponentMetrics
}

// NewGroups returns the meters of a component with groups, as set by set.
func NewGroups(
	provider metric.MeterProvider, scope string, groups domain.MetricGroups, set domain.ComponentMetrics,
) Groups {
	return Groups{provider: provider, scope: scope, groups: groups, set: set}
}

// Meter returns the meter of group.
func (g Groups) Meter(group string) metric.Meter {
	if g.provider == nil || !g.groups.Enabled(g.set, group) {
		return noop.Meter{}
	}
	return g.provider.Meter(g.scope)
}

// Enabled reports whether group is on.
func (g Groups) Enabled(group string) bool {
	return g.groups.Enabled(g.set, group)
}
