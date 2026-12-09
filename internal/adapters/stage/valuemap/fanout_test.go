// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/core/domain"
)

// targets returns the target values of the records, in order.
func targets[T interface{ GetAttributes() []*commonpb.KeyValue }](items []T) []string {
	var out []string
	for _, item := range items {
		for _, kv := range item.GetAttributes() {
			if kv.GetKey() == teamIDKey {
				out = append(out, kv.GetValue().GetStringValue())
			}
		}
	}
	return out
}

func TestFanOutCopiesARecordPerValue(t *testing.T) {
	t.Parallel()

	s, out := newStage(t, staticSpec(map[string]any{
		team0: []any{"a", "b", "c", "d"},
		team1: "e",
	}))

	original := record(stringAttr("team", team0), stringAttr("other", "kept"))
	original.Body = &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "body"}}
	event := logs([]*logspb.LogRecord{
		original,
		record(stringAttr("team", team1)),
		record(stringAttr("team", "team-9")),
	})
	before := proto.Clone(event.Logs)

	require.NoError(t, s.Notify(t.Context(), event))
	require.Len(t, out.events, 1)

	records := out.events[0].Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
	assert.Equal(t, []string{"a", "b", "c", "d", "e", "unknown"}, targets(records),
		"four copies for four values, in order, then one each for a single value and a miss")
	for _, copied := range records[:4] {
		assert.Equal(t, "body", copied.GetBody().GetStringValue(), "a copy keeps the body")
		assert.Len(t, copied.GetAttributes(), 3, "a copy keeps the other attributes")
	}
	assert.Equal(t, 6, out.events[0].RecordCount())
	assert.True(t, proto.Equal(before, event.Logs), "the shared input must not be modified")
}

func TestFanOutDeduplicatesAndEmptyListIsAMiss(t *testing.T) {
	t.Parallel()

	s, out := newStage(t, staticSpec(map[string]any{
		team0: []any{"a", "a", "b"},
		team1: []any{},
	}))

	require.NoError(t, s.Notify(t.Context(), logs([]*logspb.LogRecord{
		record(stringAttr("team", team0)),
		record(stringAttr("team", team1)),
	})))

	records := out.events[0].Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
	assert.Equal(t, []string{"a", "b", "unknown"}, targets(records))
}

func TestFanOutEverySignal(t *testing.T) {
	t.Parallel()

	s, out := newStage(t, staticSpec(map[string]any{team0: []any{"a", "b"}}))
	attrs := func() []*commonpb.KeyValue { return []*commonpb.KeyValue{stringAttr("team", team0)} }

	event := &domain.Event{
		Metrics: &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
			ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{
				{Name: "gauge", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
					DataPoints: []*metricspb.NumberDataPoint{{Attributes: attrs()}},
				}}},
				{Name: "sum", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
					DataPoints:  []*metricspb.NumberDataPoint{{Attributes: attrs()}},
					IsMonotonic: true,
				}}},
				{Name: "histogram", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
					DataPoints: []*metricspb.HistogramDataPoint{{Attributes: attrs(), Count: 3}},
				}}},
				{Name: "exponential", Data: &metricspb.Metric_ExponentialHistogram{
					ExponentialHistogram: &metricspb.ExponentialHistogram{
						DataPoints: []*metricspb.ExponentialHistogramDataPoint{{Attributes: attrs(), ZeroCount: 1}},
					},
				}},
				{Name: "summary", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
					DataPoints: []*metricspb.SummaryDataPoint{{Attributes: attrs(), Count: 2}},
				}}},
			}}},
		}}},
		Traces: &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{
			ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Attributes: attrs(), Name: "get"}}}},
		}}},
	}

	require.NoError(t, s.Notify(t.Context(), event))
	require.Len(t, out.events, 1)

	metrics := out.events[0].Metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
	require.Len(t, metrics, 5, "a metric stays one metric with its data points copied")
	both := []string{"a", "b"}
	assert.Equal(t, both, targets(metrics[0].GetGauge().GetDataPoints()))
	assert.Equal(t, both, targets(metrics[1].GetSum().GetDataPoints()))
	assert.True(t, metrics[1].GetSum().GetIsMonotonic())
	assert.Equal(t, both, targets(metrics[2].GetHistogram().GetDataPoints()))
	assert.Equal(t, uint64(3), metrics[2].GetHistogram().GetDataPoints()[1].GetCount())
	assert.Equal(t, both, targets(metrics[3].GetExponentialHistogram().GetDataPoints()))
	assert.Equal(t, both, targets(metrics[4].GetSummary().GetDataPoints()))

	spans := out.events[0].Traces.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()
	assert.Equal(t, both, targets(spans))
	assert.Equal(t, "get", spans[1].GetName())
	assert.Equal(t, 12, out.events[0].RecordCount())
}
