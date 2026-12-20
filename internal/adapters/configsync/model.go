// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package configsync

import (
	"reflect"

	"github.com/go-tram/tram/internal/core/domain"
)

type SourceSpec struct {
	Name    string          `json:"name"`
	Type    string          `json:"type"`
	Spec    map[string]any  `json:"spec"`
	Metrics map[string]bool `json:"metrics,omitempty"`
}
type StageSpec struct {
	Name    string          `json:"name"`
	Type    string          `json:"type"`
	From    string          `json:"from"`
	Spec    map[string]any  `json:"spec"`
	Metrics map[string]bool `json:"metrics,omitempty"`
}
type SinkSpec struct {
	Name    string          `json:"name"`
	Type    string          `json:"type"`
	From    string          `json:"from"`
	Spec    map[string]any  `json:"spec"`
	Metrics map[string]bool `json:"metrics,omitempty"`
}
type LineSpec struct {
	Name    string       `json:"name"`
	Source  SourceSpec   `json:"source"`
	Stages  []StageSpec  `json:"stages"`
	Sinks   []SinkSpec   `json:"sinks"`
	Metrics *MetricsSpec `json:"metrics,omitempty"`
	// Suspended keeps the line defined but does not run its source.
	Suspended *bool `json:"suspended,omitempty"`
}

// MetricsSpec and NodeMetricsSpec mirror domain.MetricsSpec; unset fields keep
// the defaults and are left out of written files.
type MetricsSpec struct {
	Records     *NodeMetricsSpec  `json:"records,omitempty"`
	Duration    *NodeMetricsSpec  `json:"duration,omitempty"`
	RequestSize *bool             `json:"request_size,omitempty"`
	Bytes       *NodeMetricsSpec  `json:"bytes,omitempty"`
	Labels      map[string]string `json:"labels,omitempty"`
}

type NodeMetricsSpec struct {
	Source *bool `json:"source,omitempty"`
	Stages *bool `json:"stages,omitempty"`
	Sinks  *bool `json:"sinks,omitempty"`
}

func (m *MetricsSpec) asDomain() domain.MetricsSpec {
	if m == nil {
		return domain.MetricsSpec{}
	}
	return domain.MetricsSpec{
		Records:     m.Records.asDomain(),
		Duration:    m.Duration.asDomain(),
		RequestSize: m.RequestSize,
		Bytes:       m.Bytes.asDomain(),
		Labels:      m.Labels,
	}
}

func (n *NodeMetricsSpec) asDomain() domain.NodeMetrics {
	if n == nil {
		return domain.NodeMetrics{}
	}
	return domain.NodeMetrics{Source: n.Source, Stages: n.Stages, Sinks: n.Sinks}
}

func metricsFromDomain(m domain.MetricsSpec) *MetricsSpec {
	spec := &MetricsSpec{
		Records:     nodeMetricsFromDomain(m.Records),
		Duration:    nodeMetricsFromDomain(m.Duration),
		RequestSize: m.RequestSize,
		Bytes:       nodeMetricsFromDomain(m.Bytes),
		Labels:      m.Labels,
	}
	if spec.Records == nil && spec.Duration == nil && spec.RequestSize == nil &&
		spec.Bytes == nil && len(spec.Labels) == 0 {
		return nil
	}
	return spec
}

func nodeMetricsFromDomain(n domain.NodeMetrics) *NodeMetricsSpec {
	if n.Source == nil && n.Stages == nil && n.Sinks == nil {
		return nil
	}
	return &NodeMetricsSpec{Source: n.Source, Stages: n.Stages, Sinks: n.Sinks}
}

type Line struct {
	Line LineSpec `json:"line"`
}

func (s *Line) Equals(other *Line) bool {
	return reflect.DeepEqual(*s, *other)
}

func (s *Line) AsDomain() *domain.LineSpec {
	stages := make([]domain.StageSpec, 0, len(s.Line.Stages))
	for _, stage := range s.Line.Stages {
		stages = append(stages, domain.StageSpec{
			Name:    stage.Name,
			Type:    stage.Type,
			From:    stage.From,
			Spec:    stage.Spec,
			Metrics: stage.Metrics,
		})
	}

	sinks := make([]domain.SinkSpec, 0, len(s.Line.Sinks))
	for _, sink := range s.Line.Sinks {
		sinks = append(sinks, domain.SinkSpec{
			Name:    sink.Name,
			Type:    sink.Type,
			From:    sink.From,
			Spec:    sink.Spec,
			Metrics: sink.Metrics,
		})
	}

	return &domain.LineSpec{
		Name: s.Line.Name,
		Source: domain.SourceSpec{
			Name:    s.Line.Source.Name,
			Type:    s.Line.Source.Type,
			Spec:    s.Line.Source.Spec,
			Metrics: s.Line.Source.Metrics,
		},
		Stages:    stages,
		Sinks:     sinks,
		Metrics:   s.Line.Metrics.asDomain(),
		Suspended: valueOf(s.Line.Suspended),
	}
}

func LineFromDomain(spec domain.LineSpec) *Line {
	stages := make([]StageSpec, 0, len(spec.Stages))
	for _, stage := range spec.Stages {
		stages = append(stages, StageSpec{
			Name:    stage.Name,
			Type:    stage.Type,
			From:    stage.From,
			Spec:    stage.Spec,
			Metrics: stage.Metrics,
		})
	}

	sinks := make([]SinkSpec, 0, len(spec.Sinks))
	for _, sink := range spec.Sinks {
		sinks = append(sinks, SinkSpec{
			Name:    sink.Name,
			Type:    sink.Type,
			From:    sink.From,
			Spec:    sink.Spec,
			Metrics: sink.Metrics,
		})
	}

	return &Line{
		Line: LineSpec{
			Name: spec.Name,
			Source: SourceSpec{
				Name:    spec.Source.Name,
				Type:    spec.Source.Type,
				Spec:    spec.Source.Spec,
				Metrics: spec.Source.Metrics,
			},
			Stages:    stages,
			Sinks:     sinks,
			Metrics:   metricsFromDomain(spec.Metrics),
			Suspended: boolPtr(spec.Suspended),
		},
	}
}

func valueOf(value *bool) bool {
	if value == nil {
		return false
	}
	return *value
}

func boolPtr(value bool) *bool {
	if !value {
		return nil
	}
	return &value
}
