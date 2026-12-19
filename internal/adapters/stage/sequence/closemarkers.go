// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/go-tram/tram/internal/adapters/otlpcopy"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
)

// stopWait bounds how long a stopping stage waits for the events it is still
// passing on and for the burn markers still queued, and how long it tries to
// send its close markers.
const stopWait = 10 * time.Second

// logTemplate is what a close marker copies of the first record of its
// epoch: the record without body and without the stage's attributes, its
// resource and its scope.
type logTemplate struct {
	resource       *resourcepb.Resource
	resourceSchema string
	scope          *commonpb.InstrumentationScope
	scopeSchema    string
	record         *logspb.LogRecord
}

// rememberTemplates keeps, for every log key of k that starts a new epoch
// with this event, its first record in data as the template of its close
// marker. data is the event as it came in, walked in the order of keysOfLogs.
func (s *Sequence) rememberTemplates(data *logspb.LogsData, k *keyed) {
	if k == nil || len(k.numbers) == 0 {
		return
	}
	want := make([]bool, len(k.distinct))
	left := 0
	for i, a := range k.numbers {
		if a.number == 1 {
			want[i] = true
			left++
		}
	}
	pos := 0
	for _, rl := range data.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				if left == 0 {
					return
				}
				key := k.keys[pos]
				pos++
				if key == "" || !want[k.index[key]] {
					continue
				}
				i := k.index[key]
				want[i] = false
				left--
				record := otlpcopy.LogRecord(r, s.attributes(r.GetAttributes(), nil))
				record.Body = nil
				s.counters.remember(string(k.signal)+keySeparator+key, k.numbers[i].epoch, &logTemplate{
					resource: rl.GetResource(), resourceSchema: rl.GetSchemaUrl(),
					scope: sl.GetScope(), scopeSchema: sl.GetSchemaUrl(),
					record: record,
				})
			}
		}
	}
}

// closeMarkers returns the close markers of the epochs in gone that have a
// template, in one event, and how many it holds. Markers of the same
// resource and scope share them. Their times are a nanosecond apart: some
// backends, like Loki, keep only one of several records with the same time
// and body in a stream.
func (s *Sequence) closeMarkers(gone []ended) (*domain.Event, int) {
	type group struct {
		resource *resourcepb.Resource
		scope    *commonpb.InstrumentationScope
	}
	now := uint64(s.now().UnixNano())
	var resources []*logspb.ResourceLogs
	byResource := map[*resourcepb.Resource]*logspb.ResourceLogs{}
	byGroup := map[group]*logspb.ScopeLogs{}
	n := 0
	for _, e := range gone {
		t := e.template
		if t == nil {
			continue
		}
		rl, ok := byResource[t.resource]
		if !ok {
			rl = &logspb.ResourceLogs{Resource: t.resource, SchemaUrl: t.resourceSchema}
			byResource[t.resource] = rl
			resources = append(resources, rl)
		}
		g := group{t.resource, t.scope}
		sl, ok := byGroup[g]
		if !ok {
			sl = &logspb.ScopeLogs{Scope: t.scope, SchemaUrl: t.scopeSchema}
			byGroup[g] = sl
			rl.ScopeLogs = append(rl.ScopeLogs, sl)
		}
		record := otlpcopy.LogRecord(t.record, s.attributes(t.record.GetAttributes(), []*commonpb.KeyValue{
			{Key: s.epochAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: e.epoch}}},
			{Key: s.numberAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: e.number}}},
			{Key: s.closedAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
		}))
		at := now + uint64(n)
		record.TimeUnixNano, record.ObservedTimeUnixNano = at, at
		sl.LogRecords = append(sl.LogRecords, record)
		n++
	}
	if n == 0 {
		return nil, 0
	}
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: resources}}, n
}

// evicted counts the counters forgotten and queues the close markers of
// their epochs. It runs under the lock of the counters.
func (s *Sequence) evicted(reason string, gone []ended) {
	s.metrics.evicted(reason, len(gone))
	if !s.closing {
		return
	}
	if event, n := s.closeMarkers(gone); event != nil {
		s.queueMarkers(queued{event: event, kind: closeKind, n: n})
	}
}

// closeAll sends the close markers of every epoch, once the events in flight
// and the queued burn markers are done; the stage's children still run.
func (s *Sequence) closeAll() {
	event, n := s.closeMarkers(s.counters.all())
	if event == nil {
		return
	}
	deadline := time.Now().Add(stopWait)
	backoff := s.markers.backoff
	var err error
	for attempt := range markerAttempts {
		if attempt > 0 {
			if time.Now().Add(backoff).After(deadline) {
				break
			}
			time.Sleep(backoff)
			backoff *= 2
		}
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		err = s.NotifySubscribers(ctx, event)
		cancel()
		if err == nil {
			s.metrics.marker(closeKind, markerSent, n)
			return
		}
		if errors.Is(err, domain.ErrEventRejected) || !time.Now().Before(deadline) {
			break
		}
	}
	s.metrics.marker(closeKind, markerFailed, n)
	s.logger.Warn("Close markers failed, the ends of their epochs stay unchecked",
		slog.Int("epochs", n), slog.Any("error", err))
}

// awaitInflight waits until no event is passed on, at most until deadline.
func (s *Sequence) awaitInflight(deadline time.Time) {
	const poll = 10 * time.Millisecond
	for s.inflight.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(poll)
	}
}
