// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence_test

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

const tenantKey = "record.attributes.get_attr('tenant')"

type collector struct {
	mu     sync.Mutex
	events []*domain.Event
	fail   error
	// failures fails as many events with fail, then passes them.
	failures int
	calls    int
	// check, if set, fails the events it returns an error for.
	check func(*domain.Event) error
}

func (c *collector) Name() string { return "collector" }
func (c *collector) From() string { return "" }
func (c *collector) Stop() error  { return nil }

func (c *collector) Notify(_ context.Context, event *domain.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.fail != nil && (c.failures == 0 || c.calls <= c.failures) {
		return c.fail
	}
	if c.check != nil {
		if err := c.check(event); err != nil {
			return err
		}
	}
	c.events = append(c.events, event)
	return nil
}

func (c *collector) received() []*domain.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.events)
}

func (c *collector) last() *domain.Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.events[len(c.events)-1]
}

func str(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func integer(key string, value int64) *commonpb.KeyValue {
	return &commonpb.KeyValue{Key: key, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: value}}}
}

// logs returns an event with one log record per tenant; an empty tenant
// gives a record without the attribute.
func logs(tenants ...string) *domain.Event {
	records := make([]*logspb.LogRecord, len(tenants))
	for i, t := range tenants {
		records[i] = &logspb.LogRecord{
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "r"}},
		}
		if t != "" {
			records[i].Attributes = []*commonpb.KeyValue{str("tenant", t)}
		}
	}
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}}}
}

func records(e *domain.Event) []*logspb.LogRecord {
	return e.Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
}

// allRecords returns the log records of every resource and scope of e.
func allRecords(e *domain.Event) []*logspb.LogRecord {
	var out []*logspb.LogRecord
	for _, rl := range e.Logs.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			out = append(out, sl.GetLogRecords()...)
		}
	}
	return out
}

type numbered struct {
	epoch         string
	number, count int64
	ok            bool
}

func numbersOf(attrs []*commonpb.KeyValue) numbered {
	var n numbered
	for _, kv := range attrs {
		switch kv.GetKey() {
		case sequence.DefaultEpochAttr:
			n.epoch, n.ok = kv.GetValue().GetStringValue(), true
		case sequence.DefaultNumberAttr:
			n.number = kv.GetValue().GetIntValue()
		case sequence.DefaultCountAttr:
			n.count = kv.GetValue().GetIntValue()
		}
	}
	return n
}

// allGroups turns every group of the stage's metrics on.
//
//nolint:gochecknoglobals // a fixture shared by the tests
var allGroups = domain.ComponentMetrics{
	sequence.GroupNumbers: true,
	sequence.GroupMarkers: true,
	sequence.GroupKeys:    true,
}

func newStage(t *testing.T, spec map[string]any, opts ...func(*options)) (*sequence.Sequence, *collector) {
	t.Helper()
	o := options{provider: noop.NewMeterProvider(), now: time.Now}
	for _, opt := range opts {
		opt(&o)
	}
	s, err := sequence.NewWithClock(
		// Every group is on, so the tests see every metric.
		domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Spec: spec, Metrics: allGroups},
		validator.New(validator.WithRequiredStructEnabled()),
		slog.New(slog.DiscardHandler), o.provider, "line", o.now,
	)
	require.NoError(t, err)
	out := &collector{}
	require.NoError(t, s.Subscribe(out))
	t.Cleanup(func() { _ = s.Stop() })
	return s, out
}

type options struct {
	provider metric.MeterProvider
	now      func() time.Time
}

func withReader(reader sdkmetric.Reader) func(*options) {
	return func(o *options) { o.provider = sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)) }
}

func TestNumbersEveryKeyOncePerEvent(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})

	require.NoError(t, s.Notify(t.Context(), logs("a", "a", "b")))
	first := records(out.last())
	a1, a2, b1 := numbersOf(first[0].GetAttributes()), numbersOf(first[1].GetAttributes()),
		numbersOf(first[2].GetAttributes())
	assert.Equal(t, numbered{epoch: a1.epoch, number: 1, count: 2, ok: true}, a1)
	assert.Equal(t, a1, a2, "records of one key in one event share the number")
	assert.Equal(t, numbered{epoch: b1.epoch, number: 1, count: 1, ok: true}, b1)
	assert.NotEqual(t, a1.epoch, b1.epoch, "every key counts in an epoch of its own")
	for _, epoch := range []string{a1.epoch, b1.epoch} {
		id, err := uuid.Parse(epoch)
		require.NoError(t, err)
		assert.Equal(t, byte(7), id[6]>>4, "the epoch is a UUIDv7")
	}

	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Equal(t, numbered{epoch: a1.epoch, number: 2, count: 1, ok: true},
		numbersOf(records(out.last())[0].GetAttributes()))
}

func TestLeavesUnkeyedRecordsAndTheInputAlone(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})

	in := logs("", "a")
	require.NoError(t, s.Notify(t.Context(), in))
	got := records(out.last())
	assert.Same(t, records(in)[0], got[0], "an unkeyed record is passed on as it is")
	assert.False(t, numbersOf(got[0].GetAttributes()).ok)
	assert.True(t, numbersOf(got[1].GetAttributes()).ok)
	assert.False(t, numbersOf(records(in)[1].GetAttributes()).ok, "the input is not changed")
}

func TestReplacesAttributesOfAnEarlierSequence(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})

	in := logs("a")
	records(in)[0].Attributes = append(records(in)[0].Attributes,
		integer(sequence.DefaultNumberAttr, 99), str(sequence.DefaultEpochAttr, "old"))
	require.NoError(t, s.Notify(t.Context(), in))
	attrs := records(out.last())[0].GetAttributes()
	assert.Len(t, attrs, 4, "tenant and the three attributes, each once")
	assert.Equal(t, int64(1), numbersOf(attrs).number)
}

func TestSignalsCountOnTheirOwn(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{
		"logs": tenantKey, "metrics": "datapoint.attributes.get_attr('tenant')",
	}})

	event := logs("a")
	event.Metrics = &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "m",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
			}}},
		}}}},
	}}}
	require.NoError(t, s.Notify(t.Context(), event))
	got := out.last()
	logNumber := numbersOf(records(got)[0].GetAttributes())
	metricNumber := numbersOf(got.Metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()[0].
		GetGauge().GetDataPoints()[0].GetAttributes())
	assert.Equal(t, int64(1), logNumber.number)
	assert.Equal(t, int64(1), metricNumber.number)
	assert.NotEqual(t, logNumber.epoch, metricNumber.epoch)
}

func TestNumbersTheDataPointsOfEveryMetricType(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"metrics": "'all'"}})

	metrics := []*metricspb.Metric{
		{Name: "gauge", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
			DataPoints: []*metricspb.NumberDataPoint{{}}}}},
		{Name: "sum", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			DataPoints: []*metricspb.NumberDataPoint{{}}, IsMonotonic: true,
			AggregationTemporality: metricspb.AggregationTemporality_AGGREGATION_TEMPORALITY_DELTA}}},
		{Name: "histogram", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: []*metricspb.HistogramDataPoint{{Count: 3}}}}},
		{Name: "exponential", Data: &metricspb.Metric_ExponentialHistogram{
			ExponentialHistogram: &metricspb.ExponentialHistogram{
				DataPoints: []*metricspb.ExponentialHistogramDataPoint{{Scale: 2}}}}},
		{Name: "summary", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
			DataPoints: []*metricspb.SummaryDataPoint{{Count: 4}}}}},
	}
	in := &domain.Event{Metrics: &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: metrics}},
	}}}}
	require.NoError(t, s.Notify(t.Context(), in))

	got := out.last().Metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
	attrs := [][]*commonpb.KeyValue{
		got[0].GetGauge().GetDataPoints()[0].GetAttributes(),
		got[1].GetSum().GetDataPoints()[0].GetAttributes(),
		got[2].GetHistogram().GetDataPoints()[0].GetAttributes(),
		got[3].GetExponentialHistogram().GetDataPoints()[0].GetAttributes(),
		got[4].GetSummary().GetDataPoints()[0].GetAttributes(),
	}
	for i, a := range attrs {
		n := numbersOf(a)
		assert.Equal(t, int64(1), n.number, got[i].GetName())
		assert.Equal(t, int64(5), n.count, "%s: all five data points share the key", got[i].GetName())
	}
	assert.True(t, got[1].GetSum().GetIsMonotonic(), "the metric's data is kept")
	assert.Equal(t, uint64(3), got[2].GetHistogram().GetDataPoints()[0].GetCount())
}

func TestIdleTTLStartsANewEpoch(t *testing.T) {
	t.Parallel()
	now := time.Unix(1000, 0)
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "idle_ttl": "1m"},
		func(o *options) { o.now = func() time.Time { return now } })

	require.NoError(t, s.Notify(t.Context(), logs("a")))
	first := numbersOf(records(out.last())[0].GetAttributes())
	now = now.Add(30 * time.Second)
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Equal(t, first.epoch, numbersOf(records(out.last())[0].GetAttributes()).epoch)

	now = now.Add(2 * time.Minute)
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	again := numbersOf(records(out.last())[0].GetAttributes())
	assert.NotEqual(t, first.epoch, again.epoch, "an idle counter is forgotten")
	assert.Equal(t, int64(1), again.number)
}

func TestMaxKeysForgetsTheKeyIdleLongest(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "max_keys": 1})

	require.NoError(t, s.Notify(t.Context(), logs("a")))
	a := numbersOf(records(out.last())[0].GetAttributes())
	require.NoError(t, s.Notify(t.Context(), logs("b")))
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	again := numbersOf(records(out.last())[0].GetAttributes())
	assert.NotEqual(t, a.epoch, again.epoch)
	assert.Equal(t, int64(1), again.number)
}

func TestAFailingKeyRejectsTheEvent(t *testing.T) {
	t.Parallel()
	s, _ := newStage(t, map[string]any{"key": map[string]any{"logs": "1"}})
	assert.ErrorIs(t, s.Notify(t.Context(), logs("a")), domain.ErrEventRejected)
}

func TestNumbersOfAFailedEventAreBurned(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}}, withReader(reader))

	out.fail = errors.New("sink down")
	require.Error(t, s.Notify(t.Context(), logs("a", "b")))
	out.fail = nil
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Equal(t, int64(2), numbersOf(records(out.last())[0].GetAttributes()).number,
		"the failed event used number 1")
	assert.Equal(t, int64(2), counter(t, reader, "tram.stage.sequence.burned"))
	assert.Equal(t, int64(3), counter(t, reader, "tram.stage.sequence.numbers"))
}

func burned(attrs []*commonpb.KeyValue) bool {
	for _, kv := range attrs {
		if kv.GetKey() == sequence.DefaultBurnedAttr {
			return kv.GetValue().GetBoolValue()
		}
	}
	return false
}

func TestABurnMarkerFollowsAFailedEvent(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	out.fail, out.failures = context.Canceled, 1

	in := logs("a", "a", "b", "")
	in.Logs.ResourceLogs[0].Resource = &resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service", "s")}}
	require.ErrorIs(t, s.Notify(t.Context(), in), context.Canceled)
	require.Eventually(t, func() bool { return len(out.received()) == 1 }, 5*time.Second, 10*time.Millisecond)

	got := out.received()[0]
	assert.Nil(t, got.Metrics)
	assert.Nil(t, got.Traces)
	require.Len(t, got.Logs.GetResourceLogs(), 1)
	assert.Same(t, in.Logs.GetResourceLogs()[0].GetResource(), got.Logs.GetResourceLogs()[0].GetResource())
	markers := records(got)
	require.Len(t, markers, 2, "one marker per key, none for the unkeyed record")
	for i, tenant := range []string{"a", "b"} {
		attrs := markers[i].GetAttributes()
		assert.Nil(t, markers[i].GetBody(), "a marker has no body")
		assert.True(t, burned(attrs))
		assert.Equal(t, "tenant", attrs[0].GetKey(), "the attributes of the key's first record")
		assert.Equal(t, tenant, attrs[0].GetValue().GetStringValue())
		n := numbersOf(attrs)
		assert.Equal(t, numbered{epoch: n.epoch, number: 1, ok: true}, n, "epoch and number, but no count")
	}
	assert.NotNil(t, records(in)[0].GetBody(), "the input is not changed")

	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Equal(t, int64(2), numbersOf(records(out.last())[0].GetAttributes()).number)
	// The sender counts the marker after it was passed on, so the count may
	// trail the marker the collector received.
	require.Eventually(t, func() bool { return markerOutcomes(t, reader)["sent"] == 1 },
		5*time.Second, time.Millisecond)
	assert.Equal(t, map[string]int64{"sent": 1, "failed": 0, "dropped": 0}, markerOutcomes(t, reader))
}

func TestBurnMarkersAreOnlyForLogs(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"burn_markers": true, "key": map[string]any{
		"logs": tenantKey, "metrics": "datapoint.attributes.get_attr('tenant')",
	}})
	out.fail, out.failures = context.Canceled, 1

	event := logs("a")
	event.Metrics = &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{{
			Name: "m",
			Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
			}}},
		}}}},
	}}}
	require.Error(t, s.Notify(t.Context(), event))
	require.Eventually(t, func() bool { return len(out.received()) == 1 }, 5*time.Second, 10*time.Millisecond)
	assert.Nil(t, out.received()[0].Metrics)
	assert.Len(t, records(out.received()[0]), 1)
}

func TestARejectedBurnMarkerIsNotRetried(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Millisecond)
	out.fail = domain.Reject(errors.New("too large"))

	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool { return markerOutcomes(t, reader)["failed"] == 1 },
		5*time.Second, 10*time.Millisecond)
	out.mu.Lock()
	defer out.mu.Unlock()
	assert.Equal(t, 1+1, out.calls, "the event, then the marker once")
}

// A marker whose path is down is retried until the path is back, however
// long that takes, and its numbers count as burned, not lost.
func TestABurnMarkerSurvivesAnOutage(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Millisecond)
	out.fail, out.failures = errors.New("sink down"), 1+20

	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool { return markerOutcomes(t, reader)["sent"] == 1 },
		5*time.Second, time.Millisecond)
	assert.Equal(t, map[string]int64{"sent": 1, "failed": 0, "dropped": 0}, markerOutcomes(t, reader))
	require.Len(t, out.received(), 1)
	assert.True(t, burned(records(out.received()[0])[0].GetAttributes()))
	out.mu.Lock()
	defer out.mu.Unlock()
	assert.Equal(t, 1+21, out.calls, "the event, 20 failed attempts and the one that passed")
}

// While the path is down, the markers wait up to marker_queue, the ones
// retried included, and the gauge shows them; beyond it they are dropped.
func TestMarkersQueueUpWhileTheirPathIsDown(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{
		"key": map[string]any{"logs": tenantKey}, "burn_markers": true, "marker_queue": 2,
	}, withReader(reader))
	s.SetMarkerBackoff(time.Millisecond)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.mu.Unlock()

	// The first marker fails and is retried; only then do the others come.
	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 1 },
		5*time.Second, time.Millisecond)
	for range 3 {
		require.Error(t, s.Notify(t.Context(), logs("a")))
	}
	assert.Equal(t, int64(2), queuedMarkers(t, reader))
	assert.Equal(t, int64(2), markerOutcomes(t, reader)["dropped"])

	out.mu.Lock()
	out.fail = nil
	out.mu.Unlock()
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 0 },
		5*time.Second, time.Millisecond)
	assert.Equal(t, map[string]int64{"sent": 2, "failed": 0, "dropped": 2}, markerOutcomes(t, reader))
}

// Markers that failed are sent together once their path is back, at most
// marker_batch_bytes in one event.
func TestFailedMarkersAreSentInBatches(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Hour)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.mu.Unlock()

	// Every marker has the same size; a batch holds three of them.
	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 1 }, 5*time.Second, time.Millisecond)
	s.SetMarkerBatchBytes(3 * int(s.WaitingMarkerBytes()))
	for range 6 {
		require.Error(t, s.Notify(t.Context(), logs("a")))
	}
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 7 },
		5*time.Second, time.Millisecond)
	out.mu.Lock()
	out.fail = nil
	out.mu.Unlock()
	// The stage stops before the hour of backoff passed: the pending markers
	// are sent once, in batches.
	require.NoError(t, s.Stop())

	var sizes []int
	for _, event := range out.received() {
		sizes = append(sizes, len(allRecords(event)))
	}
	assert.Equal(t, []int{3, 3, 1}, sizes, "seven markers in batches of three")
	assert.Equal(t, map[string]int64{"sent": 7, "failed": 0, "dropped": 0}, markerOutcomes(t, reader))
}

// Beyond marker_queue_bytes, further markers are dropped; the bytes of the
// markers sent are freed again.
func TestMarkersAreDroppedBeyondTheirBytes(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Millisecond)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.mu.Unlock()

	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 1 }, 5*time.Second, time.Millisecond)
	one := s.WaitingMarkerBytes()
	s.SetMarkerQueueBytes(int(2*one + one/2))
	for range 3 {
		require.Error(t, s.Notify(t.Context(), logs("a")))
	}
	assert.Equal(t, int64(2), queuedMarkers(t, reader))
	assert.Equal(t, 2*one, s.WaitingMarkerBytes())
	assert.Equal(t, int64(2), markerOutcomes(t, reader)["dropped"])

	out.mu.Lock()
	out.fail = nil
	out.mu.Unlock()
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 0 }, 5*time.Second, time.Millisecond)
	assert.Zero(t, s.WaitingMarkerBytes())
	assert.Equal(t, map[string]int64{"sent": 2, "failed": 0, "dropped": 2}, markerOutcomes(t, reader))
}

// The retry sends the pending markers together as soon as the path is back.
func TestARetrySendsThePendingMarkersTogether(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(20 * time.Millisecond)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.mu.Unlock()

	for range 5 {
		require.Error(t, s.Notify(t.Context(), logs("a")))
	}
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 5 },
		5*time.Second, time.Millisecond)
	out.mu.Lock()
	out.fail = nil
	out.mu.Unlock()
	require.Eventually(
		t,
		func() bool { return markerOutcomes(t, reader)["sent"] == 5 },
		5*time.Second,
		time.Millisecond,
	)
	require.Len(t, out.received(), 1, "one event for all five")
	assert.Len(t, allRecords(out.received()[0]), 5)
}

// A rejected batch is split until the marker that cannot pass is alone; the
// others are sent.
func TestARejectedBatchIsSplit(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Hour)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.check = func(event *domain.Event) error {
		for _, r := range allRecords(event) {
			if r.GetAttributes()[0].GetValue().GetStringValue() == "bad" {
				return domain.Reject(errors.New("not allowed"))
			}
		}
		return nil
	}
	out.mu.Unlock()

	for _, tenant := range []string{"a", "b", "bad", "c"} {
		require.Error(t, s.Notify(t.Context(), logs(tenant)))
	}
	require.Eventually(t, func() bool { return queuedMarkers(t, reader) == 4 },
		5*time.Second, time.Millisecond)
	out.mu.Lock()
	out.fail = nil
	out.mu.Unlock()
	require.NoError(t, s.Stop())

	var tenants []string
	for _, event := range out.received() {
		for _, r := range allRecords(event) {
			tenants = append(tenants, r.GetAttributes()[0].GetValue().GetStringValue())
		}
	}
	assert.ElementsMatch(t, []string{"a", "b", "c"}, tenants)
	assert.Equal(t, map[string]int64{"sent": 3, "failed": 1, "dropped": 0}, markerOutcomes(t, reader))
}

// A marker still retried when the stage stops is sent once more while it
// stops, before the queued ones, and counts as failed if that fails too.
func TestAMarkerRetriedWhenTheStageStopsIsSentOnceMore(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Hour)
	out.mu.Lock()
	out.fail = errors.New("sink down")
	out.mu.Unlock()

	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.Eventually(t, func() bool {
		out.mu.Lock()
		defer out.mu.Unlock()
		return out.calls == 2
	}, 5*time.Second, time.Millisecond, "the event and the marker's first attempt")
	require.NoError(t, s.Stop())

	assert.Equal(t, map[string]int64{"sent": 0, "failed": 1, "dropped": 0}, markerOutcomes(t, reader))
	out.mu.Lock()
	defer out.mu.Unlock()
	assert.Equal(t, 3, out.calls, "one more attempt while stopping, without waiting the backoff")
}

func TestNoBurnMarkersWithoutTheOption(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})
	out.fail, out.failures = context.Canceled, 1
	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Len(t, out.received(), 1, "only the second event")
}

func TestANumberedRecordIsNoMarker(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})
	in := logs("a")
	records(in)[0].Attributes = append(records(in)[0].Attributes, &commonpb.KeyValue{
		Key:   sequence.DefaultBurnedAttr,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
	})
	require.NoError(t, s.Notify(t.Context(), in))
	assert.False(t, burned(records(out.last())[0].GetAttributes()), "an earlier burned attribute is removed")
}

func TestEverySeriesStartsAtZero(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	newStage(t, map[string]any{"key": map[string]any{
		"logs": tenantKey, "metrics": "datapoint.attributes.get_attr('tenant')",
	}}, withReader(reader))

	assert.Equal(t, map[string]int64{
		"tram.stage.sequence.numbers/logs": 0, "tram.stage.sequence.numbers/metrics": 0,
		"tram.stage.sequence.burned/logs": 0, "tram.stage.sequence.burned/metrics": 0,
		"tram.stage.sequence.unkeyed/logs": 0, "tram.stage.sequence.unkeyed/metrics": 0,
		"tram.stage.sequence.evictions/idle": 0, "tram.stage.sequence.evictions/max_keys": 0,
	}, series(t, reader), "a series that first appears with its first count loses it to increase()")
}

// closed returns the epoch and number of a close marker, and whether it is
// one.
func closed(attrs []*commonpb.KeyValue) (string, int64, bool) {
	var epoch string
	var number int64
	var ok bool
	for _, kv := range attrs {
		switch kv.GetKey() {
		case sequence.DefaultEpochAttr:
			epoch = kv.GetValue().GetStringValue()
		case sequence.DefaultNumberAttr:
			number = kv.GetValue().GetIntValue()
		case sequence.DefaultClosedAttr:
			ok = kv.GetValue().GetBoolValue()
		case sequence.DefaultCountAttr, sequence.DefaultBurnedAttr:
			return "", 0, false
		}
	}
	return epoch, number, ok
}

// closeOutcomes returns the close markers counted per outcome.
func closeOutcomes(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tram.stage.sequence.close_markers" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				outcome, _ := dp.Attributes.Value("outcome")
				out[outcome.AsString()] += dp.Value
			}
		}
	}
	return out
}

func TestCloseMarkersEndEveryEpochWhenTheStageStops(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "close_markers": true},
		withReader(reader))

	first := logs("a", "b", "")
	first.Logs.ResourceLogs[0].Resource = &resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service", "s")}}
	records(first)[0].Attributes = append(records(first)[0].Attributes, str("route", "r-1"))
	require.NoError(t, s.Notify(t.Context(), first))
	epochA := numbersOf(records(out.last())[0].GetAttributes()).epoch
	epochB := numbersOf(records(out.last())[1].GetAttributes()).epoch
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	assert.Len(t, out.received(), 3, "no marker while the epochs run")

	before := time.Now()
	require.NoError(t, s.Stop())
	require.Len(t, out.received(), 4)
	got := out.last()
	require.Len(t, got.Logs.GetResourceLogs(), 1, "markers of one resource share it")
	assert.Same(t, first.Logs.GetResourceLogs()[0].GetResource(), got.Logs.GetResourceLogs()[0].GetResource())
	markers := records(got)
	require.Len(t, markers, 2, "one marker per epoch")
	want := map[string]int64{epochA: 4, epochB: 2}
	var markerA *logspb.LogRecord
	for _, m := range markers {
		epoch, last, ok := closed(m.GetAttributes())
		if epoch == epochA {
			markerA = m
		}
		require.True(t, ok, "a close marker is marked closed and has no count or burned attribute")
		assert.Equal(t, want[epoch], last, "the number after the last of the epoch")
		delete(want, epoch)
		assert.Nil(t, m.GetBody())
		assert.GreaterOrEqual(t, m.GetTimeUnixNano(), uint64(before.UnixNano()), "the time it is sent")
	}
	assert.Empty(t, want)
	assert.NotEqual(t, markers[0].GetTimeUnixNano(), markers[1].GetTimeUnixNano(),
		"backends like Loki keep one of several records with the same time and body")
	require.NotNil(t, markerA)
	attrs := markerA.GetAttributes()
	assert.Equal(t, []string{"tenant", "route"}, []string{attrs[0].GetKey(), attrs[1].GetKey()},
		"the attributes of the epoch's first record")
	assert.NotNil(t, records(first)[0].GetBody(), "the input is not changed")
	assert.Equal(t, map[string]int64{"sent": 2, "failed": 0, "dropped": 0}, closeOutcomes(t, reader))

	require.NoError(t, s.Stop())
	assert.Len(t, out.received(), 4, "a second stop sends nothing")
}

func TestCloseMarkersEndTheEpochsOfForgottenCounters(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		spec map[string]any
		wait time.Duration
	}{
		"idle":     {spec: map[string]any{"idle_ttl": "1m"}, wait: 2 * time.Minute},
		"max keys": {spec: map[string]any{"max_keys": 1}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			now := time.Now()
			spec := map[string]any{"key": map[string]any{"logs": tenantKey}, "close_markers": true}
			maps.Copy(spec, tc.spec)
			s, out := newStage(t, spec, func(o *options) { o.now = func() time.Time { return now } })

			require.NoError(t, s.Notify(t.Context(), logs("a")))
			require.NoError(t, s.Notify(t.Context(), logs("a")))
			epoch := numbersOf(records(out.last())[0].GetAttributes()).epoch
			now = now.Add(tc.wait)
			require.NoError(t, s.Notify(t.Context(), logs("b")))

			require.Eventually(t, func() bool { return len(out.received()) == 4 }, 5*time.Second, 10*time.Millisecond)
			var markers []*logspb.LogRecord
			for _, e := range out.received() {
				for _, r := range records(e) {
					if _, _, ok := closed(r.GetAttributes()); ok {
						markers = append(markers, r)
					}
				}
			}
			require.Len(t, markers, 1, "only a's epoch ended")
			gotEpoch, last, _ := closed(markers[0].GetAttributes())
			assert.Equal(t, epoch, gotEpoch)
			assert.Equal(t, int64(3), last, "the number after the last")
		})
	}
}

// gate blocks every event until it is opened, and records them.
type gate struct {
	collector

	entered chan struct{}
	open    chan struct{}
	once    sync.Once
}

func (g *gate) Notify(ctx context.Context, event *domain.Event) error {
	g.once.Do(func() { close(g.entered) })
	<-g.open
	return g.collector.Notify(ctx, event)
}

func TestAStopWaitsForTheEventsInFlightBeforeClosing(t *testing.T) {
	t.Parallel()
	s, err := sequence.New(domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Spec: map[string]any{
		"key": map[string]any{"logs": tenantKey}, "close_markers": true,
	}}, validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
		noop.NewMeterProvider(), domain.LineContext{Name: "line"})
	require.NoError(t, err)
	out := &gate{entered: make(chan struct{}), open: make(chan struct{})}
	require.NoError(t, s.Subscribe(out))

	go func() { _ = s.Notify(context.Background(), logs("a")) }()
	<-out.entered
	stopped := make(chan struct{})
	go func() {
		_ = s.Stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("the stop did not wait for the event in flight")
	case <-time.After(100 * time.Millisecond):
	}
	close(out.open)
	<-stopped

	got := out.received()
	require.Len(t, got, 2)
	assert.Equal(t, int64(1), numbersOf(records(got[0])[0].GetAttributes()).number)
	_, last, ok := closed(records(got[1])[0].GetAttributes())
	assert.True(t, ok, "the close marker follows the event")
	assert.Equal(t, int64(2), last)
}

func TestQueuedBurnMarkersGoOutBeforeTheCloseMarkers(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{
		"key": map[string]any{"logs": tenantKey}, "burn_markers": true, "close_markers": true,
	})
	out.fail, out.failures = context.Canceled, 1
	require.Error(t, s.Notify(t.Context(), logs("a")))
	require.NoError(t, s.Stop())

	got := out.received()
	require.Len(t, got, 2)
	assert.True(t, burned(records(got[0])[0].GetAttributes()), "the burn marker of number 1")
	_, last, ok := closed(records(got[1])[0].GetAttributes())
	assert.True(t, ok)
	assert.Equal(t, int64(2), last, "the burned number 1 is not taken again")
}

func TestFailingCloseMarkersAreCounted(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "close_markers": true},
		withReader(reader))
	s.SetMarkerBackoff(time.Millisecond)
	require.NoError(t, s.Notify(t.Context(), logs("a", "b")))
	out.fail = errors.New("sink down")
	require.NoError(t, s.Stop())
	assert.Equal(t, map[string]int64{"sent": 0, "failed": 2, "dropped": 0}, closeOutcomes(t, reader))
	out.mu.Lock()
	defer out.mu.Unlock()
	assert.Equal(t, 1+3, out.calls, "the event, then three attempts")
}

func TestNoCloseMarkersWithoutTheOption(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}, "burn_markers": true})
	require.NoError(t, s.Notify(t.Context(), logs("a")))
	require.NoError(t, s.Stop())
	assert.Len(t, out.received(), 1)
}

func TestAnIncomingClosedAttributeIsRemoved(t *testing.T) {
	t.Parallel()
	s, out := newStage(t, map[string]any{"key": map[string]any{"logs": tenantKey}})
	in := logs("a")
	records(in)[0].Attributes = append(records(in)[0].Attributes, &commonpb.KeyValue{
		Key:   sequence.DefaultClosedAttr,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
	})
	require.NoError(t, s.Notify(t.Context(), in))
	for _, kv := range records(out.last())[0].GetAttributes() {
		assert.NotEqual(t, sequence.DefaultClosedAttr, kv.GetKey(), "an earlier closed attribute is removed")
	}
}

func TestInvalidSpecs(t *testing.T) {
	t.Parallel()
	for name, spec := range map[string]map[string]any{
		"no key":          {},
		"empty key":       {"key": map[string]any{}},
		"same attributes": {"key": map[string]any{"logs": tenantKey}, "number_attr": sequence.DefaultEpochAttr},
		"negative ttl":    {"key": map[string]any{"logs": tenantKey}, "idle_ttl": "-1s"},
		"invalid ttl":     {"key": map[string]any{"logs": tenantKey}, "idle_ttl": "soon"},
		"invalid key":     {"key": map[string]any{"logs": "record."}},
		"negative max":    {"key": map[string]any{"logs": tenantKey}, "max_keys": -1},
		"same as burned":  {"key": map[string]any{"logs": tenantKey}, "burned_attr": sequence.DefaultCountAttr},
		"markers, no logs": {
			"key": map[string]any{"metrics": "datapoint.attributes.get_attr('tenant')"}, "burn_markers": true,
		},
		"close markers, no logs": {
			"key": map[string]any{"metrics": "datapoint.attributes.get_attr('tenant')"}, "close_markers": true,
		},
		"same as closed":        {"key": map[string]any{"logs": tenantKey}, "closed_attr": sequence.DefaultBurnedAttr},
		"negative marker bytes": {"key": map[string]any{"logs": tenantKey}, "marker_queue_bytes": -1},
		"tiny marker batch":     {"key": map[string]any{"logs": tenantKey}, "marker_batch_bytes": 100},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := sequence.New(domain.StageSpec{Name: "seq", Type: sequence.Type, Spec: spec},
				validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
				noop.NewMeterProvider(), domain.LineContext{Name: "line"})
			assert.Error(t, err)
		})
	}
}

// markerOutcomes returns the burn markers counted per outcome.
func markerOutcomes(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tram.stage.sequence.burn_markers" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				outcome, _ := dp.Attributes.Value("outcome")
				out[outcome.AsString()] += dp.Value
			}
		}
	}
	return out
}

// counter returns the sum of the counter named name.
func counter(t *testing.T, reader sdkmetric.Reader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				total += dp.Value
			}
		}
	}
	return total
}

// series returns every counter series as name/label, the label being the
// signal or the eviction reason.
func series(t *testing.T, reader sdkmetric.Reader) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				label, found := dp.Attributes.Value("signal")
				if !found {
					label, _ = dp.Attributes.Value("op")
				}
				out[m.Name+"/"+label.AsString()] += dp.Value
			}
		}
	}
	return out
}

func TestTheMetricsCarryTheLabelsOfTheLine(t *testing.T) {
	t.Parallel()
	reader := sdkmetric.NewManualReader()
	line := domain.LineContext{Name: "line", Metrics: domain.MetricsSpec{Labels: map[string]string{"router_id": "r1"}}}
	s, err := sequence.New(
		domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Metrics: allGroups, Spec: map[string]any{
			"key": map[string]any{"logs": tenantKey},
		}},
		validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)), line,
	)
	require.NoError(t, err)
	require.NoError(t, s.Subscribe(&collector{}))
	t.Cleanup(func() { _ = s.Stop() })

	require.NoError(t, s.Notify(t.Context(), logs("a")))

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var seen int
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				v, found := dp.Attributes.Value("router_id")
				assert.True(t, found && v.AsString() == "r1", "%s carries the line's labels", m.Name)
				seen++
			}
		}
	}
	assert.Positive(t, seen)
}

// queuedMarkers returns the value of the queued markers gauge, or -1 without it.
func queuedMarkers(t *testing.T, reader sdkmetric.Reader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			g, ok := m.Data.(metricdata.Gauge[int64])
			if ok && m.Name == "tram.stage.sequence.markers_queued" && len(g.DataPoints) > 0 {
				return g.DataPoints[0].Value
			}
		}
	}
	return -1
}
