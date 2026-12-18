// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"github.com/go-tram/tram/internal/adapters/otlpcopy"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// The number... functions build the copy of a signal's data the stage passes
// on. They walk the data in the order the keysOf... functions did, so each
// entry meets its own key. Containers are new, entries are shallow copies
// with attributes of their own, and unkeyed entries are the originals.

// numberEntries returns items with the stage's attributes on every keyed one.
func numberEntries[T any](
	s *Sequence,
	k *keyed,
	items []T,
	attrs func(T) []*commonpb.KeyValue,
	copyWith func(T, []*commonpb.KeyValue) T,
) []T {
	out := make([]T, len(items))
	for i, item := range items {
		a, count, ok := k.next()
		if !ok {
			out[i] = item
			continue
		}
		out[i] = copyWith(item, s.attributes(attrs(item), a, count))
	}
	return out
}

func (s *Sequence) numberLogs(data *logspb.LogsData, k *keyed) *logspb.LogsData {
	resources := make([]*logspb.ResourceLogs, len(data.GetResourceLogs()))
	for i, rl := range data.GetResourceLogs() {
		scopes := make([]*logspb.ScopeLogs, len(rl.GetScopeLogs()))
		for j, sl := range rl.GetScopeLogs() {
			scopes[j] = &logspb.ScopeLogs{
				Scope:     sl.GetScope(),
				SchemaUrl: sl.GetSchemaUrl(),
				LogRecords: numberEntries(s, k, sl.GetLogRecords(),
					(*logspb.LogRecord).GetAttributes, otlpcopy.LogRecord),
			}
		}
		resources[i] = &logspb.ResourceLogs{Resource: rl.GetResource(), SchemaUrl: rl.GetSchemaUrl(), ScopeLogs: scopes}
	}
	return &logspb.LogsData{ResourceLogs: resources}
}

func (s *Sequence) numberTraces(data *tracepb.TracesData, k *keyed) *tracepb.TracesData {
	resources := make([]*tracepb.ResourceSpans, len(data.GetResourceSpans()))
	for i, rs := range data.GetResourceSpans() {
		scopes := make([]*tracepb.ScopeSpans, len(rs.GetScopeSpans()))
		for j, ss := range rs.GetScopeSpans() {
			scopes[j] = &tracepb.ScopeSpans{
				Scope:     ss.GetScope(),
				SchemaUrl: ss.GetSchemaUrl(),
				Spans:     numberEntries(s, k, ss.GetSpans(), (*tracepb.Span).GetAttributes, otlpcopy.Span),
			}
		}
		resources[i] = &tracepb.ResourceSpans{
			Resource:   rs.GetResource(),
			SchemaUrl:  rs.GetSchemaUrl(),
			ScopeSpans: scopes,
		}
	}
	return &tracepb.TracesData{ResourceSpans: resources}
}

func (s *Sequence) numberMetrics(data *metricspb.MetricsData, k *keyed) *metricspb.MetricsData {
	resources := make([]*metricspb.ResourceMetrics, len(data.GetResourceMetrics()))
	for i, rm := range data.GetResourceMetrics() {
		scopes := make([]*metricspb.ScopeMetrics, len(rm.GetScopeMetrics()))
		for j, sm := range rm.GetScopeMetrics() {
			metrics := make([]*metricspb.Metric, len(sm.GetMetrics()))
			for n, m := range sm.GetMetrics() {
				metrics[n] = s.numberMetric(m, k)
			}
			scopes[j] = &metricspb.ScopeMetrics{Scope: sm.GetScope(), SchemaUrl: sm.GetSchemaUrl(), Metrics: metrics}
		}
		resources[i] = &metricspb.ResourceMetrics{
			Resource: rm.GetResource(), SchemaUrl: rm.GetSchemaUrl(), ScopeMetrics: scopes,
		}
	}
	return &metricspb.MetricsData{ResourceMetrics: resources}
}

// numberMetric copies m with numbered data points; a metric without data
// points stays as it is.
func (s *Sequence) numberMetric(m *metricspb.Metric, k *keyed) *metricspb.Metric {
	out := otlpcopy.MetricWithoutData(m)
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		out.Data = &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
			DataPoints: numberEntries(s, k, data.Gauge.GetDataPoints(),
				(*metricspb.NumberDataPoint).GetAttributes, otlpcopy.NumberDataPoint),
		}}
	case *metricspb.Metric_Sum:
		out.Data = &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			DataPoints: numberEntries(s, k, data.Sum.GetDataPoints(),
				(*metricspb.NumberDataPoint).GetAttributes, otlpcopy.NumberDataPoint),
			AggregationTemporality: data.Sum.GetAggregationTemporality(),
			IsMonotonic:            data.Sum.GetIsMonotonic(),
		}}
	case *metricspb.Metric_Histogram:
		out.Data = &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: numberEntries(s, k, data.Histogram.GetDataPoints(),
				(*metricspb.HistogramDataPoint).GetAttributes, otlpcopy.HistogramDataPoint),
			AggregationTemporality: data.Histogram.GetAggregationTemporality(),
		}}
	case *metricspb.Metric_ExponentialHistogram:
		out.Data = &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
			DataPoints: numberEntries(s, k, data.ExponentialHistogram.GetDataPoints(),
				(*metricspb.ExponentialHistogramDataPoint).GetAttributes, otlpcopy.ExponentialHistogramDataPoint),
			AggregationTemporality: data.ExponentialHistogram.GetAggregationTemporality(),
		}}
	case *metricspb.Metric_Summary:
		out.Data = &metricspb.Metric_Summary{Summary: &metricspb.Summary{
			DataPoints: numberEntries(s, k, data.Summary.GetDataPoints(),
				(*metricspb.SummaryDataPoint).GetAttributes, otlpcopy.SummaryDataPoint),
		}}
	default:
		return m
	}
	return out
}
