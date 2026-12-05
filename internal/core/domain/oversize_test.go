// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

func encode(e *domain.Event) ([]byte, error) {
	_, body, err := e.MarshalOTLPData()
	return body, err
}

// entry is an entry of a payload with the resource and scope it is in.
type entry struct {
	resource, scope, entry proto.Message
}

func logEntries(d *logspb.LogsData) []entry {
	var out []entry
	for _, r := range d.GetResourceLogs() {
		for _, s := range r.GetScopeLogs() {
			for _, e := range s.GetLogRecords() {
				out = append(out, entry{r.GetResource(), s.GetScope(), e})
			}
		}
	}
	return out
}

func spanEntries(d *tracepb.TracesData) []entry {
	var out []entry
	for _, r := range d.GetResourceSpans() {
		for _, s := range r.GetScopeSpans() {
			for _, e := range s.GetSpans() {
				out = append(out, entry{r.GetResource(), s.GetScope(), e})
			}
		}
	}
	return out
}

// dataPointEntries lists the gauge data points, each with its metric's name.
func dataPointEntries(d *metricspb.MetricsData) []entry {
	var out []entry
	for _, r := range d.GetResourceMetrics() {
		for _, s := range r.GetScopeMetrics() {
			for _, m := range s.GetMetrics() {
				for _, p := range m.GetGauge().GetDataPoints() {
					out = append(out, entry{r.GetResource(), s.GetScope(), &metricspb.Metric{
						Name: m.GetName(),
						Unit: m.GetUnit(),
						Data: &metricspb.Metric_Gauge{
							Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{p}},
						},
					}})
				}
			}
		}
	}
	return out
}

func entriesOf(t *testing.T, signal domain.Signal, body []byte) []entry {
	t.Helper()
	e, err := domain.UnmarshalOTLPData(signal, body)
	require.NoError(t, err)
	switch signal {
	case domain.SignalLogs:
		return logEntries(e.Logs)
	case domain.SignalTraces:
		return spanEntries(e.Traces)
	case domain.SignalMetrics:
		return dataPointEntries(e.Metrics)
	}
	return nil
}

// requireSplit checks what EncodeToFit promises: every part fits, and the
// parts hold every entry once, in order, in its resource and scope.
func requireSplit(t *testing.T, event *domain.Event, limit int) [][]byte {
	t.Helper()
	signal, whole, err := event.MarshalOTLPData()
	require.NoError(t, err)

	bodies, err := domain.EncodeToFit(event, limit, encode)
	require.NoError(t, err)

	var got []entry
	for _, body := range bodies {
		assert.LessOrEqual(t, len(body), limit)
		got = append(got, entriesOf(t, signal, body)...)
	}
	want := entriesOf(t, signal, whole)
	require.Len(t, got, len(want))
	for i := range want {
		assert.True(t, proto.Equal(want[i].resource, got[i].resource), "resource of entry %d", i)
		assert.True(t, proto.Equal(want[i].scope, got[i].scope), "scope of entry %d", i)
		assert.True(t, proto.Equal(want[i].entry, got[i].entry), "entry %d", i)
	}
	return bodies
}

func TestEncodeToFitSplitsEverySignal(t *testing.T) {
	t.Parallel()

	shape := otlpgen.Shape{Records: 100, Resources: 7, Teams: 1, Attributes: 4}
	for _, event := range []*domain.Event{
		{Logs: otlpgen.Logs(shape)},
		{Traces: otlpgen.Traces(shape)},
		{Metrics: otlpgen.Metrics(shape)},
	} {
		whole, err := encode(event)
		require.NoError(t, err)
		bodies := requireSplit(t, event, len(whole)/5)
		assert.GreaterOrEqual(t, len(bodies), 5)
	}
}

func TestEncodeToFitKeepsWhatFits(t *testing.T) {
	t.Parallel()

	event := &domain.Event{Logs: otlpgen.Logs(otlpgen.Shape{Records: 10, Resources: 2, Attributes: 4})}
	whole, err := encode(event)
	require.NoError(t, err)

	bodies, err := domain.EncodeToFit(event, len(whole), encode)
	require.NoError(t, err)
	assert.Equal(t, [][]byte{whole}, bodies)
}

// A single metric with many data points splits along its data points, each
// part with the metric's name and unit.
func TestEncodeToFitSplitsOneMetric(t *testing.T) {
	t.Parallel()

	points := make([]*metricspb.NumberDataPoint, 50)
	for i := range points {
		points[i] = &metricspb.NumberDataPoint{
			TimeUnixNano: uint64(i), Value: &metricspb.NumberDataPoint_AsInt{AsInt: int64(i)},
		}
	}
	event := &domain.Event{Metrics: &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "requests", Unit: "1",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: points}},
		}}}},
	}}}}
	whole, err := encode(event)
	require.NoError(t, err)

	bodies := requireSplit(t, event, len(whole)/4)
	assert.Greater(t, len(bodies), 1)
}

func TestEncodeToFitRejectsAnEntryLargerThanTheLimit(t *testing.T) {
	t.Parallel()

	event := &domain.Event{Logs: otlpgen.Logs(otlpgen.Shape{Records: 4, Resources: 1, Attributes: 4})}
	one := &domain.Event{Logs: otlpgen.Logs(otlpgen.Shape{Records: 1, Resources: 1, Attributes: 4})}
	single, err := encode(one)
	require.NoError(t, err)

	_, err = domain.EncodeToFit(event, len(single)/2, encode)
	require.ErrorIs(t, err, domain.ErrEntryTooLarge)
}

func TestHalveEventNeedsTwoEntries(t *testing.T) {
	t.Parallel()

	one := &domain.Event{Traces: otlpgen.Traces(otlpgen.Shape{Records: 1, Resources: 1, Attributes: 1})}
	_, _, ok := domain.HalveEvent(one)
	assert.False(t, ok)

	three := &domain.Event{Traces: otlpgen.Traces(otlpgen.Shape{Records: 3, Resources: 1, Attributes: 1})}
	first, second, ok := domain.HalveEvent(three)
	require.True(t, ok)
	assert.Len(t, spanEntries(first.Traces), 1)
	assert.Len(t, spanEntries(second.Traces), 2)
}
