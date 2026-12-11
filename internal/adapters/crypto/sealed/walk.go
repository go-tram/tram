// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sealed

import (
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// EntryFunc maps the attributes and body of one entry: a log record, a span
// or a metric data point. Spans and data points have no body; theirs is
// always nil and has to stay nil.
type EntryFunc func(attrs []*commonpb.KeyValue, body *commonpb.AnyValue) ([]*commonpb.KeyValue, *commonpb.AnyValue, error)

// The walkers return a copy of the data with fn applied to every entry.
// Events are shared between the subscribers of a component, so nothing of
// data is modified: the containers down to the entries are new, everything
// fn does not touch is shared with data.

// Logs applies fn to every log record.
func Logs(data *logspb.LogsData, fn EntryFunc) (*logspb.LogsData, error) {
	resources := make([]*logspb.ResourceLogs, len(data.GetResourceLogs()))
	for i, rl := range data.GetResourceLogs() {
		scopes := make([]*logspb.ScopeLogs, len(rl.GetScopeLogs()))
		for j, sl := range rl.GetScopeLogs() {
			records := make([]*logspb.LogRecord, len(sl.GetLogRecords()))
			for k, r := range sl.GetLogRecords() {
				attrs, body, err := fn(r.GetAttributes(), r.GetBody())
				if err != nil {
					return nil, err
				}
				records[k] = &logspb.LogRecord{
					TimeUnixNano:           r.GetTimeUnixNano(),
					ObservedTimeUnixNano:   r.GetObservedTimeUnixNano(),
					SeverityNumber:         r.GetSeverityNumber(),
					SeverityText:           r.GetSeverityText(),
					Body:                   body,
					Attributes:             attrs,
					DroppedAttributesCount: r.GetDroppedAttributesCount(),
					Flags:                  r.GetFlags(),
					TraceId:                r.GetTraceId(),
					SpanId:                 r.GetSpanId(),
					EventName:              r.GetEventName(),
				}
			}
			scopes[j] = &logspb.ScopeLogs{Scope: sl.GetScope(), SchemaUrl: sl.GetSchemaUrl(), LogRecords: records}
		}
		resources[i] = &logspb.ResourceLogs{Resource: rl.GetResource(), SchemaUrl: rl.GetSchemaUrl(), ScopeLogs: scopes}
	}
	return &logspb.LogsData{ResourceLogs: resources}, nil
}

// Traces applies fn to every span.
func Traces(data *tracepb.TracesData, fn EntryFunc) (*tracepb.TracesData, error) {
	resources := make([]*tracepb.ResourceSpans, len(data.GetResourceSpans()))
	for i, rs := range data.GetResourceSpans() {
		scopes := make([]*tracepb.ScopeSpans, len(rs.GetScopeSpans()))
		for j, ss := range rs.GetScopeSpans() {
			spans := make([]*tracepb.Span, len(ss.GetSpans()))
			for k, s := range ss.GetSpans() {
				attrs, err := attributesOnly(fn, s.GetAttributes())
				if err != nil {
					return nil, err
				}
				spans[k] = &tracepb.Span{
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
				}
			}
			scopes[j] = &tracepb.ScopeSpans{Scope: ss.GetScope(), SchemaUrl: ss.GetSchemaUrl(), Spans: spans}
		}
		resources[i] = &tracepb.ResourceSpans{
			Resource:   rs.GetResource(),
			SchemaUrl:  rs.GetSchemaUrl(),
			ScopeSpans: scopes,
		}
	}
	return &tracepb.TracesData{ResourceSpans: resources}, nil
}

// Metrics applies fn to every data point of every metric type.
func Metrics(data *metricspb.MetricsData, fn EntryFunc) (*metricspb.MetricsData, error) {
	resources := make([]*metricspb.ResourceMetrics, len(data.GetResourceMetrics()))
	for i, rm := range data.GetResourceMetrics() {
		scopes := make([]*metricspb.ScopeMetrics, len(rm.GetScopeMetrics()))
		for j, sm := range rm.GetScopeMetrics() {
			metrics := make([]*metricspb.Metric, len(sm.GetMetrics()))
			for k, m := range sm.GetMetrics() {
				mapped, err := metric(m, fn)
				if err != nil {
					return nil, err
				}
				metrics[k] = mapped
			}
			scopes[j] = &metricspb.ScopeMetrics{Scope: sm.GetScope(), SchemaUrl: sm.GetSchemaUrl(), Metrics: metrics}
		}
		resources[i] = &metricspb.ResourceMetrics{
			Resource: rm.GetResource(), SchemaUrl: rm.GetSchemaUrl(), ScopeMetrics: scopes,
		}
	}
	return &metricspb.MetricsData{ResourceMetrics: resources}, nil
}

func metric(m *metricspb.Metric, fn EntryFunc) (*metricspb.Metric, error) {
	out := &metricspb.Metric{
		Name: m.GetName(), Description: m.GetDescription(), Unit: m.GetUnit(), Metadata: m.GetMetadata(),
	}
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		points, err := numberPoints(data.Gauge.GetDataPoints(), fn)
		if err != nil {
			return nil, err
		}
		out.Data = &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}}
	case *metricspb.Metric_Sum:
		points, err := numberPoints(data.Sum.GetDataPoints(), fn)
		if err != nil {
			return nil, err
		}
		out.Data = &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			DataPoints:             points,
			AggregationTemporality: data.Sum.GetAggregationTemporality(),
			IsMonotonic:            data.Sum.GetIsMonotonic(),
		}}
	case *metricspb.Metric_Histogram:
		points, err := mapPoints(data.Histogram.GetDataPoints(), fn, histogramPoint)
		if err != nil {
			return nil, err
		}
		out.Data = &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: points, AggregationTemporality: data.Histogram.GetAggregationTemporality(),
		}}
	case *metricspb.Metric_ExponentialHistogram:
		points, err := mapPoints(data.ExponentialHistogram.GetDataPoints(), fn, exponentialHistogramPoint)
		if err != nil {
			return nil, err
		}
		out.Data = &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
			DataPoints: points, AggregationTemporality: data.ExponentialHistogram.GetAggregationTemporality(),
		}}
	case *metricspb.Metric_Summary:
		points, err := mapPoints(data.Summary.GetDataPoints(), fn, summaryPoint)
		if err != nil {
			return nil, err
		}
		out.Data = &metricspb.Metric_Summary{Summary: &metricspb.Summary{DataPoints: points}}
	default:
		out.Data = m.GetData()
	}
	return out, nil
}

func numberPoints(in []*metricspb.NumberDataPoint, fn EntryFunc) ([]*metricspb.NumberDataPoint, error) {
	return mapPoints(in, fn, numberPoint)
}

// mapPoints maps the attributes of data points of one type; withAttrs
// copies a point with new attributes.
func mapPoints[T interface{ GetAttributes() []*commonpb.KeyValue }](
	in []T,
	fn EntryFunc,
	withAttrs func(T, []*commonpb.KeyValue) T,
) ([]T, error) {
	out := make([]T, len(in))
	for i, dp := range in {
		attrs, err := attributesOnly(fn, dp.GetAttributes())
		if err != nil {
			return nil, err
		}
		out[i] = withAttrs(dp, attrs)
	}
	return out, nil
}

// attributesOnly applies fn to an entry without a body.
func attributesOnly(fn EntryFunc, attrs []*commonpb.KeyValue) ([]*commonpb.KeyValue, error) {
	out, _, err := fn(attrs, nil)
	return out, err
}

func numberPoint(dp *metricspb.NumberDataPoint, attrs []*commonpb.KeyValue) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Value:             dp.GetValue(),
		Exemplars:         dp.GetExemplars(),
		Flags:             dp.GetFlags(),
	}
}

func histogramPoint(dp *metricspb.HistogramDataPoint, attrs []*commonpb.KeyValue) *metricspb.HistogramDataPoint {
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

func exponentialHistogramPoint(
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

func summaryPoint(dp *metricspb.SummaryDataPoint, attrs []*commonpb.KeyValue) *metricspb.SummaryDataPoint {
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
