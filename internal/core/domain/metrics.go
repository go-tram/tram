// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
)

// LineContext is what the factories pass on of the line a component
// belongs to.
type LineContext struct {
	// Name is the name of the line.
	Name string
	// Metrics are the metrics settings of the line.
	Metrics MetricsSpec
}

// MetricsSpec chooses the metrics a line records. Every node is a series of
// its own per metric, so lines with many stages, or many alike lines, can
// leave out what they do not need. Unset fields keep their defaults.
type MetricsSpec struct {
	// Records covers tram.node.records and tram.node.records.out.
	Records NodeMetrics
	// Duration covers tram.node.duration. A node's duration includes the
	// nodes below it, so the time of the stages is the source's duration
	// minus the sinks'.
	Duration NodeMetrics
	// RequestSize covers tram.source.request.size, recorded by sources only.
	// Defaults to true.
	RequestSize *bool
	// Lookups covers the lookup outcomes and values of value map stages,
	// counted per record. Defaults to false.
	Lookups *bool
	// Tables covers the state of the tables of value map stages: entries,
	// staleness, connection and updates. Defaults to true.
	Tables *bool
	// Bytes covers tram.node.bytes, the size of the OTLP data a node
	// received. Sinks default to true, sources and stages to false.
	Bytes NodeMetrics
	// Labels are added to every metric of the line, the core's and the
	// components'. A line has one value per label, so they add no series.
	Labels map[string]string
}

// MaxMetricLabels is the most labels a line may add to its metrics.
const MaxMetricLabels = 16

// maxMetricLabelValue is the longest value of a label, in bytes.
const maxMetricLabelValue = 256

var metricLabelPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// ReservedMetricLabels are the labels TRAM sets itself, which a line cannot
// add.
func ReservedMetricLabels() []string {
	return []string{"line", "node", "kind", "signal", "outcome", "encoding", "body", "op"}
}

// ValidateMetricLabels checks the labels a line adds to its metrics: at most
// MaxMetricLabels, names of letters, digits and underscores that do not start
// with a digit or two underscores and are not set by TRAM, and values of at
// most 256 bytes.
func ValidateMetricLabels(labels map[string]string) error {
	if len(labels) > MaxMetricLabels {
		return fmt.Errorf("%w: %d labels, at most %d", ErrInvalidMetricLabels, len(labels), MaxMetricLabels)
	}
	for _, name := range slices.Sorted(maps.Keys(labels)) {
		switch {
		case !metricLabelPattern.MatchString(name) || len(name) > 1 && name[:2] == "__":
			return fmt.Errorf("%w: name %q must match %s and not start with __",
				ErrInvalidMetricLabels, name, metricLabelPattern)
		case slices.Contains(ReservedMetricLabels(), name):
			return fmt.Errorf("%w: %q is set by TRAM", ErrInvalidMetricLabels, name)
		case len(labels[name]) > maxMetricLabelValue:
			return fmt.Errorf(
				"%w: value of %q is longer than %d bytes",
				ErrInvalidMetricLabels,
				name,
				maxMetricLabelValue,
			)
		}
	}
	return nil
}

// NodeMetrics enables a metric per kind of node. Sources and sinks default to
// true, stages to false, unless the metric says otherwise.
type NodeMetrics struct {
	Source *bool
	Stages *bool
	Sinks  *bool
}

// Enabled reports whether nodes of the kind record the metric.
func (m NodeMetrics) Enabled(kind NodeKind) bool {
	return m.enabled(kind, true)
}

// enabled reports whether nodes of the kind record the metric; sinks default
// to true, stages to false and sources to source.
func (m NodeMetrics) enabled(kind NodeKind, source bool) bool {
	switch kind {
	case KindSource:
		return valueOr(m.Source, source)
	case KindStage:
		return valueOr(m.Stages, false)
	case KindSink:
		return valueOr(m.Sinks, true)
	default:
		return false
	}
}

// BytesEnabled reports whether nodes of the kind record tram.node.bytes.
// Sources default to false: tram.source.request.size has their sizes.
func (m MetricsSpec) BytesEnabled(kind NodeKind) bool {
	return m.Bytes.enabled(kind, false)
}

// RequestSizeEnabled reports whether sources record the size of requests.
func (m MetricsSpec) RequestSizeEnabled() bool {
	return valueOr(m.RequestSize, true)
}

// LookupsEnabled reports whether value map stages count their lookups.
func (m MetricsSpec) LookupsEnabled() bool {
	return valueOr(m.Lookups, false)
}

// TablesEnabled reports whether value map stages report the state of their
// tables.
func (m MetricsSpec) TablesEnabled() bool {
	return valueOr(m.Tables, true)
}

// Equal compares the effective settings, so an unset field equals its default.
func (m MetricsSpec) Equal(o MetricsSpec) bool {
	return m.Records.Equal(o.Records) && m.Duration.Equal(o.Duration) &&
		m.RequestSizeEnabled() == o.RequestSizeEnabled() &&
		m.LookupsEnabled() == o.LookupsEnabled() &&
		m.TablesEnabled() == o.TablesEnabled() &&
		m.bytesEqual(o) &&
		maps.Equal(m.Labels, o.Labels)
}

func (m MetricsSpec) bytesEqual(o MetricsSpec) bool {
	for _, kind := range []NodeKind{KindSource, KindStage, KindSink} {
		if m.BytesEnabled(kind) != o.BytesEnabled(kind) {
			return false
		}
	}
	return true
}

// Equal compares the effective settings, so an unset field equals its default.
func (m NodeMetrics) Equal(o NodeMetrics) bool {
	for _, kind := range []NodeKind{KindSource, KindStage, KindSink} {
		if m.Enabled(kind) != o.Enabled(kind) {
			return false
		}
	}
	return true
}

func valueOr(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}
