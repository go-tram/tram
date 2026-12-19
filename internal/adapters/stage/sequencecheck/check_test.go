// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/adapters/stage/sequencecheck"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

const epochA = "0193d5a2-7c41-7e3a-9b2f-4c1d8e6a0f12"

type collector struct {
	mu     sync.Mutex
	events []*domain.Event
	fail   error
}

func (c *collector) Name() string { return "collector" }
func (c *collector) From() string { return "" }
func (c *collector) Stop() error  { return nil }

func (c *collector) Notify(_ context.Context, event *domain.Event) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fail != nil {
		return c.fail
	}
	c.events = append(c.events, event)
	return nil
}

func (c *collector) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.events)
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

// rec is one numbered log record of tenant.
type rec struct {
	epoch         string
	number, count int64
}

func event(records ...rec) *domain.Event {
	out := make([]*logspb.LogRecord, len(records))
	for i, r := range records {
		out[i] = &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
			str("tenant", "t-1"),
			str(sequence.DefaultEpochAttr, r.epoch),
			integer(sequence.DefaultNumberAttr, r.number),
			integer(sequence.DefaultCountAttr, r.count),
		}}
	}
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: out}},
	}}}}
}

func one(n int64) *domain.Event { return event(rec{epochA, n, 1}) }

// marker is the burn marker of number n: no count, the burned attribute set.
func marker(n int64) *domain.Event {
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{Attributes: []*commonpb.KeyValue{
			str("tenant", "t-1"),
			str(sequence.DefaultEpochAttr, epochA),
			integer(sequence.DefaultNumberAttr, n),
			{
				Key:   sequence.DefaultBurnedAttr,
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
			},
		}}}}},
	}}}}
}

type harness struct {
	check  *sequencecheck.Check
	out    *collector
	reader *sdkmetric.ManualReader
	logs   *bytes.Buffer
	now    time.Time
}

func newHarness(t *testing.T, spec map[string]any) *harness {
	t.Helper()
	h := &harness{
		reader: sdkmetric.NewManualReader(),
		logs:   &bytes.Buffer{},
		// After epochA began: the check did not see it begin.
		now: time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC),
		out: &collector{},
	}
	c, err := sequencecheck.NewWithClock(
		domain.StageSpec{Name: "check", Type: sequencecheck.Type, From: "in", Spec: spec},
		validator.New(validator.WithRequiredStructEnabled()),
		slog.New(slog.NewTextHandler(h.logs, nil)),
		sdkmetric.NewMeterProvider(sdkmetric.WithReader(h.reader)), "line",
		func() time.Time { return h.now },
	)
	require.NoError(t, err)
	require.NoError(t, c.Subscribe(h.out))
	t.Cleanup(func() { _ = c.Stop() })
	h.check = c
	return h
}

func (h *harness) send(t *testing.T, events ...*domain.Event) {
	t.Helper()
	for _, e := range events {
		require.NoError(t, h.check.Notify(t.Context(), e))
	}
}

// outcomes returns the numbers counted per outcome.
func (h *harness) outcomes(t *testing.T) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, h.reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tram.stage.sequence_check.numbers" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Sum[int64]).DataPoints {
				if dp.Value == 0 {
					continue // every outcome starts at zero
				}
				outcome, _ := dp.Attributes.Value("outcome")
				out[outcome.AsString()] += dp.Value
			}
		}
	}
	return out
}

func TestInOrderNumbersAreOK(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, one(1), one(2), one(3))
	assert.Equal(t, map[string]int64{"ok": 3}, h.outcomes(t))
	assert.Equal(t, 3, h.out.count(), "every event is passed on")
}

func TestEverySeriesStartsAtZero(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})

	var rm metricdata.ResourceMetrics
	require.NoError(t, h.reader.Collect(t.Context(), &rm))
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				label, found := dp.Attributes.Value("outcome")
				if !found {
					label, _ = dp.Attributes.Value("signal")
				}
				got[m.Name+"/"+label.AsString()] = dp.Value
			}
		}
	}
	want := map[string]int64{}
	for _, outcome := range []string{
		"ok", "reordered", "duplicate", "lost", "late", "incomplete", "burned", "before_start",
	} {
		want["tram.stage.sequence_check.numbers/"+outcome] = 0
	}
	for _, signal := range []string{"logs", "metrics", "traces"} {
		want["tram.stage.sequence_check.unsequenced/"+signal] = 0
	}
	want["tram.stage.sequence_check.closes/checked"] = 0
	want["tram.stage.sequence_check.closes/unchecked"] = 0
	assert.Equal(t, want, got, "a series that first appears with its first count loses it to increase()")
}

func TestAMissingNumberIsLostAfterTheGapTimeout(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m", "key": map[string]any{
		"logs": "record.attributes.get_attr('tenant')",
	}})
	h.send(t, one(1), one(4))

	h.now = h.now.Add(30 * time.Second)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2}, h.outcomes(t), "within the timeout the numbers may still come")

	h.now = h.now.Add(time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "lost": 2}, h.outcomes(t))
	assert.Contains(t, h.logs.String(), "Numbers lost")
	assert.Contains(t, h.logs.String(), "from=2 to=3")
	assert.Contains(t, h.logs.String(), "key=t-1", "the log names the key")

	h.send(t, one(2))
	assert.Equal(t, int64(1), h.outcomes(t)["late"], "a lost number that arrives after all is late")
}

func TestANumberAfterALaterOneIsReordered(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, one(1), one(3), one(2))
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "reordered": 1}, h.outcomes(t))
}

func TestANumberAgainIsADuplicate(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, one(1), one(2), one(2), one(1))
	assert.Equal(t, map[string]int64{"ok": 2, "duplicate": 2}, h.outcomes(t))
}

func TestRecordsOfANumberAddUpOverEvents(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	// Number 1 has three records, split over two events.
	h.send(t, event(rec{epochA, 1, 3}, rec{epochA, 1, 3}), event(rec{epochA, 1, 3}))
	assert.Equal(t, map[string]int64{"ok": 1}, h.outcomes(t))

	// Number 2 has two records; one never arrives.
	h.send(t, event(rec{epochA, 2, 2}))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 1, "incomplete": 1}, h.outcomes(t))

	// Number 3 arrives twice in one event, e.g. merged by a batch.
	h.send(t, event(rec{epochA, 3, 1}, rec{epochA, 3, 1}))
	assert.Equal(t, int64(1), h.outcomes(t)["duplicate"])
}

func TestAnEpochIsCheckedFromTheFirstNumberSeen(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, one(5), one(6), one(3))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "before_start": 1}, h.outcomes(t), "nothing before 5 is lost")
}

func TestEpochsAreCheckedOnTheirOwn(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	const epochB = "0193d5a2-7c41-7e3a-9b2f-4c1d8e6a0f13"
	h.send(t, one(1), event(rec{epochB, 1, 1}), one(2), event(rec{epochB, 2, 1}))
	assert.Equal(t, map[string]int64{"ok": 4}, h.outcomes(t))
}

func TestAFailedEventIsNotRecorded(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, one(1))
	h.out.fail = errors.New("sink down")
	require.Error(t, h.check.Notify(t.Context(), one(2)))
	h.out.fail = nil
	h.send(t, one(2), one(3))
	assert.Equal(t, map[string]int64{"ok": 3}, h.outcomes(t), "the redelivered event is no duplicate")
}

func TestAForgottenEpochCountsWhatItWaitedForAsLost(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1h", "idle_ttl": "1m"})
	h.send(t, one(1), one(3))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "lost": 1}, h.outcomes(t))

	h.send(t, one(7))
	assert.Equal(t, int64(3), h.outcomes(t)["ok"], "the epoch starts anew")
}

func TestARecordWithoutNumbersIsUnsequenced(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{}}}},
	}}}})
	assert.Empty(t, h.outcomes(t))
	assert.Equal(t, 1, h.out.count())
}

func TestABurnMarkerSettlesItsNumber(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, one(1), one(3), marker(2), marker(5))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "burned": 2, "lost": 1}, h.outcomes(t),
		"2 and 5 are burned, 4 was skipped by marker 5 and is lost")
	assert.Equal(t, 4, h.out.count(), "markers are passed on like events")
}

func TestABurnMarkerAfterTheGapTimeoutIsLate(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, one(1), one(3))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	h.send(t, marker(2))
	assert.Equal(t, map[string]int64{"ok": 2, "lost": 1, "late": 1}, h.outcomes(t))
}

func TestABurnMarkerForADeliveredNumberIsADuplicate(t *testing.T) {
	t.Parallel()
	h := newHarness(t, nil)
	h.send(t, one(1), marker(1), marker(2), one(2))
	assert.Equal(t, map[string]int64{"ok": 1, "burned": 1, "duplicate": 2}, h.outcomes(t))
}

func TestABurnMarkerSettlesAnIncompleteNumber(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, event(rec{epochA, 1, 3}), marker(1))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"burned": 1}, h.outcomes(t))
}

// TestCountsTheBurnMarkersOfTheSequenceStage runs both stages in a row: the
// third event fails once, and its marker settles its numbers.
func TestCountsTheBurnMarkersOfTheSequenceStage(t *testing.T) {
	t.Parallel()
	v := validator.New(validator.WithRequiredStructEnabled())
	seq, err := sequence.New(domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Spec: map[string]any{
		"key": map[string]any{"logs": "record.attributes.get_attr('tenant')"}, "burn_markers": true,
	}}, v, slog.New(slog.DiscardHandler), noop.NewMeterProvider(), "line")
	require.NoError(t, err)
	t.Cleanup(func() { _ = seq.Stop() })
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})

	failer := &failNth{next: h.check, fail: 3}
	require.NoError(t, seq.Subscribe(failer))
	for i := range 5 {
		in := &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
				{Attributes: []*commonpb.KeyValue{str("tenant", "b")}},
			}}},
		}}}}
		notifyErr := seq.Notify(t.Context(), in)
		if i == 2 {
			require.Error(t, notifyErr)
			continue
		}
		require.NoError(t, notifyErr)
	}
	require.Eventually(t, func() bool { return h.outcomes(t)["burned"] == 2 }, 5*time.Second, 10*time.Millisecond)
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 8, "burned": 2}, h.outcomes(t), "nothing is lost")
}

// failNth fails the fail-th event and passes every other on to next.
type failNth struct {
	next domain.Subscriber
	fail int
	n    int
	mu   sync.Mutex
}

func (f *failNth) Name() string { return "fail" }
func (f *failNth) From() string { return "" }
func (f *failNth) Stop() error  { return nil }

func (f *failNth) Notify(ctx context.Context, e *domain.Event) error {
	f.mu.Lock()
	f.n++
	n := f.n
	f.mu.Unlock()
	if n == f.fail {
		return context.Canceled
	}
	return f.next.Notify(ctx, e)
}

// TestChecksWhatTheSequenceStageNumbered runs both stages in a row: every
// event passes, and dropping one is reported.
func TestChecksWhatTheSequenceStageNumbered(t *testing.T) {
	t.Parallel()
	v := validator.New(validator.WithRequiredStructEnabled())
	seq, err := sequence.New(domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Spec: map[string]any{
		"key": map[string]any{"logs": "record.attributes.get_attr('tenant')"},
	}}, v, slog.New(slog.DiscardHandler), noop.NewMeterProvider(), "line")
	require.NoError(t, err)
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})

	dropper := &dropNth{next: h.check, drop: 3}
	require.NoError(t, seq.Subscribe(dropper))
	for range 5 {
		in := &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
				{Attributes: []*commonpb.KeyValue{str("tenant", "b")}},
			}}},
		}}}}
		require.NoError(t, seq.Notify(t.Context(), in))
	}
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 8, "lost": 2}, h.outcomes(t),
		"the third event of both keys is lost")
}

// dropNth passes every event on to next but the drop-th.
type dropNth struct {
	next domain.Subscriber
	drop int
	n    int
}

func (d *dropNth) Name() string { return "drop" }
func (d *dropNth) From() string { return "" }
func (d *dropNth) Stop() error  { return nil }

func (d *dropNth) Notify(ctx context.Context, e *domain.Event) error {
	d.n++
	if d.n == d.drop {
		return nil
	}
	return d.next.Notify(ctx, e)
}

// closeMarker is the close marker of epoch: its last number, no number.
func closeMarker(epoch string, last int64) *domain.Event {
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{Attributes: []*commonpb.KeyValue{
			str("tenant", "t-1"),
			str(sequence.DefaultEpochAttr, epoch),
			integer(sequence.DefaultLastAttr, last),
		}}}}},
	}}}}
}

// epochAt returns a UUIDv7 epoch created at t.
func epochAt(t time.Time) string {
	u := uuid.NewV7()
	ms := t.UnixMilli()
	for i := range 6 {
		u[i] = byte(ms >> (8 * (5 - i)))
	}
	return u.String()
}

// closes returns the close markers counted per outcome.
func (h *harness) closes(t *testing.T) map[string]int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, h.reader.Collect(t.Context(), &rm))
	out := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "tram.stage.sequence_check.closes" {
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

func TestACloseMarkerExpectsEveryNumberUpToTheLast(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m", "key": map[string]any{
		"logs": "record.attributes.get_attr('tenant')",
	}})
	h.send(t, one(1), one(2), closeMarker(epochA, 4))
	assert.Equal(t, map[string]int64{"ok": 2}, h.outcomes(t), "3 and 4 may still arrive")
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "lost": 2}, h.outcomes(t))
	assert.Contains(t, h.logs.String(), "from=3 to=4 numbers=2 key=t-1")
	assert.Equal(t, map[string]int64{"checked": 1, "unchecked": 0}, h.closes(t))
	assert.Equal(t, 3, h.out.count(), "close markers are passed on like events")
}

func TestNumbersUpToTheLastSettleTheirGap(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, one(1), closeMarker(epochA, 3), one(3), one(2))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 1, "reordered": 2}, h.outcomes(t))
}

func TestACloseMarkerAgainChangesNothing(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, one(1), one(2), closeMarker(epochA, 2), closeMarker(epochA, 2), closeMarker(epochA, 1))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2}, h.outcomes(t))
	assert.Equal(t, map[string]int64{"checked": 3, "unchecked": 0}, h.closes(t))
}

func TestAnEpochTheCheckSawBeginIsCheckedFromOne(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	epoch := epochAt(h.now.Add(2 * time.Minute))
	h.send(t, event(rec{epoch, 3, 1}), event(rec{epoch, 4, 1}))
	h.now = h.now.Add(4 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 2, "lost": 2}, h.outcomes(t), "1 and 2 are lost, not before the start")
}

func TestAnEpochThatBeganAroundTheStartIsCheckedFromTheFirstNumberSeen(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	epoch := epochAt(h.now.Add(30 * time.Second))
	h.send(t, event(rec{epoch, 3, 1}), event(rec{epoch, 1, 1}))
	h.now = h.now.Add(4 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 1, "before_start": 1}, h.outcomes(t), "within the clock margin")
}

func TestACloseMarkerOfAnEpochWithoutNumbers(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.send(t, closeMarker(epochAt(h.now.Add(2*time.Minute)), 5), closeMarker(epochA, 7))
	h.now = h.now.Add(4 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"lost": 5}, h.outcomes(t),
		"every number of the epoch the check saw begin; nothing of the one that began before")
	assert.Equal(t, map[string]int64{"checked": 1, "unchecked": 1}, h.closes(t))
}

func TestAForgottenEpochIsNotCheckedFromOneAgain(t *testing.T) {
	t.Parallel()
	h := newHarness(t, map[string]any{"gap_timeout": "1m", "idle_ttl": "10m"})
	epoch := epochAt(h.now.Add(2 * time.Minute))
	h.now = h.now.Add(3 * time.Minute)
	h.send(t, event(rec{epoch, 1, 1}), event(rec{epoch, 2, 1}))
	h.now = h.now.Add(20 * time.Minute)
	h.check.Sweep(t.Context())
	h.send(t, event(rec{epoch, 3, 1}), closeMarker(epoch, 4))
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 3, "lost": 1}, h.outcomes(t),
		"after the epoch was forgotten, its numbers are checked from the next one, not from 1")

	h.send(t, closeMarker(epochAt(h.now.Add(-30*time.Minute)), 5))
	assert.Equal(t, map[string]int64{"checked": 1, "unchecked": 1}, h.closes(t),
		"an epoch older than the idle TTL may have been forgotten")
}

// TestFindsTheLossAtTheEndOfAnEpoch runs both stages in a row: the last
// event of a key is dropped, and the close marker sent when the sequence
// stage stops reveals it.
func TestFindsTheLossAtTheEndOfAnEpoch(t *testing.T) {
	t.Parallel()
	v := validator.New(validator.WithRequiredStructEnabled())
	seq, err := sequence.New(domain.StageSpec{Name: "seq", Type: sequence.Type, From: "in", Spec: map[string]any{
		"key": map[string]any{"logs": "record.attributes.get_attr('tenant')"}, "close_markers": true,
	}}, v, slog.New(slog.DiscardHandler), noop.NewMeterProvider(), "line")
	require.NoError(t, err)
	h := newHarness(t, map[string]any{"gap_timeout": "1m"})
	h.now = time.Now()

	dropper := &dropNth{next: h.check, drop: 5}
	require.NoError(t, seq.Subscribe(dropper))
	for range 5 {
		in := &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{
				{Attributes: []*commonpb.KeyValue{str("tenant", "a")}},
			}}},
		}}}}
		require.NoError(t, seq.Notify(t.Context(), in))
	}
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 4}, h.outcomes(t), "without its end, the loss is not seen")

	require.NoError(t, seq.Stop())
	h.now = h.now.Add(2 * time.Minute)
	h.check.Sweep(t.Context())
	assert.Equal(t, map[string]int64{"ok": 4, "lost": 1}, h.outcomes(t))
}

func TestInvalidSpecs(t *testing.T) {
	t.Parallel()
	for name, spec := range map[string]map[string]any{
		"same attributes": {"count_attr": sequence.DefaultNumberAttr},
		"same as burned":  {"burned_attr": sequence.DefaultEpochAttr},
		"same as last":    {"last_attr": sequence.DefaultCountAttr},
		"zero timeout":    {"gap_timeout": "0s"},
		"invalid timeout": {"gap_timeout": "soon"},
		"negative ttl":    {"idle_ttl": "-1s"},
		"invalid key":     {"key": map[string]any{"logs": "record."}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := sequencecheck.New(domain.StageSpec{Name: "c", Type: sequencecheck.Type, Spec: spec},
				validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
				noop.NewMeterProvider(), "line")
			assert.Error(t, err)
		})
	}
}

func TestSweepInterval(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 100*time.Millisecond, sequencecheck.SweepInterval(time.Millisecond))
	assert.Equal(t, 2*time.Second, sequencecheck.SweepInterval(8*time.Second))
	assert.Equal(t, 10*time.Second, sequencecheck.SweepInterval(time.Hour))
}
