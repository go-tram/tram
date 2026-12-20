// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package api

import (
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/go-tram/tram/internal/core/domain"
	v1 "github.com/go-tram/tram/pkg/gen/go/tram/v1"
)

func pbLineToLineSpec(req *v1.Line) domain.LineSpec {
	source := pbSourceToSourceSpec(req.GetSource())
	return domain.LineSpec{
		Name:      req.GetName(),
		Source:    source,
		Stages:    mmap(req.GetStages(), pbStageToStageSpec),
		Sinks:     mmap(req.GetSinks(), pbSinkToSinkSpec),
		Metrics:   pbMetricsToMetricsSpec(req.GetMetrics()),
		Suspended: req.GetSuspended(),
	}
}

// The optional fields are pointers, so an unset field keeps its default.
func pbMetricsToMetricsSpec(req *v1.Metrics) domain.MetricsSpec {
	if req == nil {
		return domain.MetricsSpec{}
	}
	return domain.MetricsSpec{
		Records:     pbNodeMetricsToNodeMetrics(req.GetRecords()),
		Duration:    pbNodeMetricsToNodeMetrics(req.GetDuration()),
		RequestSize: req.RequestSize,
		Bytes:       pbNodeMetricsToNodeMetrics(req.GetBytes()),
		Labels:      req.GetLabels(),
	}
}

func pbNodeMetricsToNodeMetrics(req *v1.NodeMetrics) domain.NodeMetrics {
	if req == nil {
		return domain.NodeMetrics{}
	}
	return domain.NodeMetrics{Source: req.Source, Stages: req.Stages, Sinks: req.Sinks}
}

func pbSourceToSourceSpec(req *v1.Source) domain.SourceSpec {
	return domain.SourceSpec{
		Name:    req.GetName(),
		Type:    req.GetType(),
		Spec:    req.GetSpec().AsMap(),
		Metrics: req.GetMetrics(),
	}
}

func pbStageToStageSpec(req *v1.Stage) domain.StageSpec {
	return domain.StageSpec{
		Name:    req.GetName(),
		Type:    req.GetType(),
		From:    req.GetFrom(),
		Spec:    req.GetSpec().AsMap(),
		Metrics: req.GetMetrics(),
	}
}

func pbSinkToSinkSpec(req *v1.Sink) domain.SinkSpec {
	return domain.SinkSpec{
		Name:    req.GetName(),
		Type:    req.GetType(),
		From:    req.GetFrom(),
		Spec:    req.GetSpec().AsMap(),
		Metrics: req.GetMetrics(),
	}
}

func lineSpecToPBLine(spec domain.LineSpec) *v1.Line {
	return &v1.Line{
		Name:      spec.Name,
		Source:    sourceSpecToPBSource(spec.Source),
		Stages:    mmap(spec.Stages, stageSpecToPBStage),
		Sinks:     mmap(spec.Sinks, sinkSpecToPBSink),
		Metrics:   metricsSpecToPBMetrics(spec.Metrics),
		Suspended: &spec.Suspended,
	}
}

// Unset settings stay unset, so responses show what the line sets.
func metricsSpecToPBMetrics(spec domain.MetricsSpec) *v1.Metrics {
	records := nodeMetricsToPBNodeMetrics(spec.Records)
	duration := nodeMetricsToPBNodeMetrics(spec.Duration)
	bytes := nodeMetricsToPBNodeMetrics(spec.Bytes)
	if records == nil && duration == nil && spec.RequestSize == nil &&
		bytes == nil && len(spec.Labels) == 0 {
		return nil
	}
	return &v1.Metrics{
		Records:     records,
		Duration:    duration,
		RequestSize: spec.RequestSize,
		Bytes:       bytes,
		Labels:      spec.Labels,
	}
}

func nodeMetricsToPBNodeMetrics(spec domain.NodeMetrics) *v1.NodeMetrics {
	if spec.Source == nil && spec.Stages == nil && spec.Sinks == nil {
		return nil
	}
	return &v1.NodeMetrics{Source: spec.Source, Stages: spec.Stages, Sinks: spec.Sinks}
}

func sourceSpecToPBSource(spec domain.SourceSpec) *v1.Source {
	pbSpec, _ := structpb.NewValue(spec.Spec)
	return &v1.Source{
		Name:    spec.Name,
		Type:    spec.Type,
		Spec:    pbSpec.GetStructValue(),
		Metrics: spec.Metrics,
	}
}

func stageSpecToPBStage(spec domain.StageSpec) *v1.Stage {
	pbSpec, _ := structpb.NewValue(spec.Spec)
	return &v1.Stage{
		Name:    spec.Name,
		Type:    spec.Type,
		From:    spec.From,
		Spec:    pbSpec.GetStructValue(),
		Metrics: spec.Metrics,
	}
}

func sinkSpecToPBSink(spec domain.SinkSpec) *v1.Sink {
	pbSpec, _ := structpb.NewValue(spec.Spec)
	return &v1.Sink{
		Name:    spec.Name,
		Type:    spec.Type,
		From:    spec.From,
		Spec:    pbSpec.GetStructValue(),
		Metrics: spec.Metrics,
	}
}

func mmap[T, S any](in []T, f func(T) S) []S {
	out := make([]S, len(in))
	for i, v := range in {
		out[i] = f(v)
	}
	return out
}

func linePlanToPB(plan *domain.LinePlan) *v1.LinePlan {
	if plan == nil {
		return nil
	}
	return &v1.LinePlan{
		Action:         linePlanActionToPB(plan.Action),
		SourceReplaced: plan.SourceReplaced,
		CreatedNodes:   plan.CreatedNodes,
		StoppedNodes:   plan.StoppedNodes,
	}
}

func linePlanActionToPB(action domain.LinePlanAction) v1.LinePlanAction {
	switch action {
	case domain.LinePlanActionNoop:
		return v1.LinePlanAction_LINE_PLAN_ACTION_NOOP
	case domain.LinePlanActionHotSwap:
		return v1.LinePlanAction_LINE_PLAN_ACTION_HOT_SWAP
	case domain.LinePlanActionRebuild:
		return v1.LinePlanAction_LINE_PLAN_ACTION_REBUILD
	default:
		return v1.LinePlanAction_LINE_PLAN_ACTION_UNSPECIFIED
	}
}

// LineToPB is the line of the API for spec, e.g. for a client.
func LineToPB(spec domain.LineSpec) *v1.Line { return lineSpecToPBLine(spec) }

// LineFromPB is the spec of the line of the API.
func LineFromPB(line *v1.Line) domain.LineSpec { return pbLineToLineSpec(line) }
