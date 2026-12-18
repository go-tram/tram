// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package otlpcopy makes shallow copies of OTLP resources, scopes, log
// records, spans and data points with attributes of their own, for stages
// that change attributes: an event is shared by the branches of a line, so a
// stage must not change it.
// A copy shares every other field with the original; a deep copy would cost
// about ten times as much. The test of the package fails when OTLP gains a
// field the copies miss.
package otlpcopy

import (
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// Resource returns a copy of r with attrs as its attributes, nil for nil.
func Resource(r *resourcepb.Resource, attrs []*commonpb.KeyValue) *resourcepb.Resource {
	if r == nil {
		return nil
	}
	return &resourcepb.Resource{
		Attributes:             attrs,
		DroppedAttributesCount: r.GetDroppedAttributesCount(),
		EntityRefs:             r.GetEntityRefs(),
	}
}

// Scope returns a copy of s with attrs as its attributes, nil for nil.
func Scope(s *commonpb.InstrumentationScope, attrs []*commonpb.KeyValue) *commonpb.InstrumentationScope {
	if s == nil {
		return nil
	}
	return &commonpb.InstrumentationScope{
		Name:                   s.GetName(),
		Version:                s.GetVersion(),
		Attributes:             attrs,
		DroppedAttributesCount: s.GetDroppedAttributesCount(),
	}
}

// LogRecord returns a copy of r with attrs as its attributes.
func LogRecord(r *logspb.LogRecord, attrs []*commonpb.KeyValue) *logspb.LogRecord {
	return &logspb.LogRecord{
		TimeUnixNano:           r.GetTimeUnixNano(),
		ObservedTimeUnixNano:   r.GetObservedTimeUnixNano(),
		SeverityNumber:         r.GetSeverityNumber(),
		SeverityText:           r.GetSeverityText(),
		Body:                   r.GetBody(),
		Attributes:             attrs,
		DroppedAttributesCount: r.GetDroppedAttributesCount(),
		Flags:                  r.GetFlags(),
		TraceId:                r.GetTraceId(),
		SpanId:                 r.GetSpanId(),
		EventName:              r.GetEventName(),
	}
}

// Span returns a copy of s with attrs as its attributes.
func Span(s *tracepb.Span, attrs []*commonpb.KeyValue) *tracepb.Span {
	return &tracepb.Span{
		TraceId:                s.GetTraceId(),
		SpanId:                 s.GetSpanId(),
		TraceState:             s.GetTraceState(),
		ParentSpanId:           s.GetParentSpanId(),
		Flags:                  s.GetFlags(),
		Name:                   s.GetName(),
		Kind:                   s.GetKind(),
		StartTimeUnixNano:      s.GetStartTimeUnixNano(),
		EndTimeUnixNano:        s.GetEndTimeUnixNano(),
		Attributes:             attrs,
		DroppedAttributesCount: s.GetDroppedAttributesCount(),
		Events:                 s.GetEvents(),
		DroppedEventsCount:     s.GetDroppedEventsCount(),
		Links:                  s.GetLinks(),
		DroppedLinksCount:      s.GetDroppedLinksCount(),
		Status:                 s.GetStatus(),
		Type:                   s.GetType(),
	}
}

// MetricWithoutData returns a copy of m without its data, which the caller
// sets.
func MetricWithoutData(m *metricspb.Metric) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        m.GetName(),
		Description: m.GetDescription(),
		Unit:        m.GetUnit(),
		Metadata:    m.GetMetadata(),
	}
}

// NumberDataPoint returns a copy of dp with attrs as its attributes.
func NumberDataPoint(dp *metricspb.NumberDataPoint, attrs []*commonpb.KeyValue) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Value:             dp.GetValue(),
		Exemplars:         dp.GetExemplars(),
		Flags:             dp.GetFlags(),
	}
}

// HistogramDataPoint returns a copy of dp with attrs as its attributes.
func HistogramDataPoint(
	dp *metricspb.HistogramDataPoint,
	attrs []*commonpb.KeyValue,
) *metricspb.HistogramDataPoint {
	return &metricspb.HistogramDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.Sum,
		BucketCounts:      dp.GetBucketCounts(),
		ExplicitBounds:    dp.GetExplicitBounds(),
		Exemplars:         dp.GetExemplars(),
		Flags:             dp.GetFlags(),
		Min:               dp.Min,
		Max:               dp.Max,
	}
}

// ExponentialHistogramDataPoint returns a copy of dp with attrs as its
// attributes.
func ExponentialHistogramDataPoint(
	dp *metricspb.ExponentialHistogramDataPoint,
	attrs []*commonpb.KeyValue,
) *metricspb.ExponentialHistogramDataPoint {
	return &metricspb.ExponentialHistogramDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.Sum,
		Scale:             dp.GetScale(),
		ZeroCount:         dp.GetZeroCount(),
		Positive:          dp.GetPositive(),
		Negative:          dp.GetNegative(),
		Flags:             dp.GetFlags(),
		Exemplars:         dp.GetExemplars(),
		Min:               dp.Min,
		Max:               dp.Max,
		ZeroThreshold:     dp.GetZeroThreshold(),
	}
}

// SummaryDataPoint returns a copy of dp with attrs as its attributes.
func SummaryDataPoint(dp *metricspb.SummaryDataPoint, attrs []*commonpb.KeyValue) *metricspb.SummaryDataPoint {
	return &metricspb.SummaryDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.GetSum(),
		QuantileValues:    dp.GetQuantileValues(),
		Flags:             dp.GetFlags(),
	}
}
