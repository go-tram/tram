// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-tram/tram/internal/adapters/otlpcopy"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// Sending of burn and close markers. A marker is retried until it is sent,
// rejected or the stage stops, so it survives an outage of its path; one
// that cannot be sent is dropped: its numbers stay gaps, so a loss is never
// taken for a burn.
const (
	// DefaultMarkerQueue bounds the events of markers waiting to be sent,
	// unless marker_queue sets it.
	DefaultMarkerQueue = 1024
	// markerAttempts is how often the close markers of a stopping stage are
	// sent before they are dropped.
	markerAttempts = 3
	// markerTimeout bounds one attempt.
	markerTimeout = 10 * time.Second
	// markerBackoff is the wait before the second attempt, doubled before
	// every further one up to maxMarkerBackoff.
	markerBackoff       = time.Second
	maxMarkerBackoff    = 10 * time.Second
	markerBackoffGrowth = 2
)

// Outcomes of a burn marker, the values of the outcome label.
const (
	markerSent    = "sent"
	markerFailed  = "failed"
	markerDropped = "dropped"
)

func markerOutcomes() []string { return []string{markerSent, markerFailed, markerDropped} }

// markerKind tells burn markers from close markers, for the metrics and the
// log.
type markerKind int

const (
	burnKind markerKind = iota
	closeKind
)

// queued is an event of markers waiting to be sent: n markers of kind, for
// close markers one per epoch, for burn markers one per event.
type queued struct {
	event *domain.Event
	kind  markerKind
	n     int
}

// markerSender sends markers from a goroutine of its own, so a failed event,
// or one that ends an epoch, does not wait for them.
type markerSender struct {
	queue      chan queued
	stop       chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	backoff    time.Duration
	maxBackoff time.Duration
	// retrying holds the event being retried, not in the queue any more.
	retrying atomic.Int64
	// head is the event that was being retried when the stage stopped; it is
	// sent first while draining. Only the sender goroutine uses it.
	head *queued
}

func newMarkerSender(size int) *markerSender {
	return &markerSender{
		queue:      make(chan queued, size),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
		backoff:    markerBackoff,
		maxBackoff: maxMarkerBackoff,
	}
}

// waiting is the number of events of markers waiting to be sent, including
// the one being retried.
func (m *markerSender) waiting() int {
	return len(m.queue) + int(m.retrying.Load())
}

// burnMarkers returns the burn markers of the log numbers in k: per key, a
// copy of its first record in data without body and count, with the epoch,
// the number and the burned attribute. data is the event as it came in,
// walked in the order of keysOfLogs.
func (s *Sequence) burnMarkers(data *logspb.LogsData, k *keyed) *domain.Event {
	if k == nil || len(k.numbers) == 0 {
		return nil
	}
	marked := make([]bool, len(k.distinct))
	pos := 0
	var resources []*logspb.ResourceLogs
	for _, rl := range data.GetResourceLogs() {
		var scopes []*logspb.ScopeLogs
		for _, sl := range rl.GetScopeLogs() {
			var records []*logspb.LogRecord
			for _, r := range sl.GetLogRecords() {
				key := k.keys[pos]
				pos++
				if key == "" || marked[k.index[key]] {
					continue
				}
				i := k.index[key]
				marked[i] = true
				records = append(records, s.markerRecord(r, k.numbers[i]))
			}
			if len(records) > 0 {
				scopes = append(scopes, &logspb.ScopeLogs{
					Scope: sl.GetScope(), SchemaUrl: sl.GetSchemaUrl(), LogRecords: records,
				})
			}
		}
		if len(scopes) > 0 {
			resources = append(resources, &logspb.ResourceLogs{
				Resource: rl.GetResource(), SchemaUrl: rl.GetSchemaUrl(), ScopeLogs: scopes,
			})
		}
	}
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: resources}}
}

// markerRecord copies r as the marker of a: its attributes and metadata, so
// routing and validation further down treat it like r, but no body.
func (s *Sequence) markerRecord(r *logspb.LogRecord, a assignment) *logspb.LogRecord {
	out := otlpcopy.LogRecord(r, s.attributes(r.GetAttributes(), []*commonpb.KeyValue{
		{Key: s.epochAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: a.epoch}}},
		{Key: s.numberAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: a.number}}},
		{Key: s.burnedAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
	}))
	out.Body = nil
	return out
}

// queueMarkers queues markers for sending, or drops them if the queue is
// full.
func (s *Sequence) queueMarkers(q queued) {
	select {
	case s.markers.queue <- q:
	default:
		s.metrics.marker(q.kind, markerDropped, q.n)
	}
}

// sendMarkers sends the queued markers until the stage stops, then the rest,
// once each, until stopWait passed; what is left then is dropped.
func (s *Sequence) sendMarkers() {
	defer close(s.markers.done)
	for {
		select {
		case <-s.markers.stop:
			s.drainMarkers(time.Now().Add(stopWait))
			return
		default:
		}
		select {
		case <-s.markers.stop:
		case q := <-s.markers.queue:
			s.sendMarker(q)
		}
	}
}

// drainMarkers sends the marker that was being retried and every queued
// marker once, until deadline, and drops the rest.
func (s *Sequence) drainMarkers(deadline time.Time) {
	if head := s.markers.head; head != nil {
		s.markers.head = nil
		s.drainOne(*head, deadline)
		s.markers.retrying.Store(0)
	}
	for {
		select {
		case q := <-s.markers.queue:
			s.drainOne(q, deadline)
		default:
			return
		}
	}
}

// drainOne sends q once, unless deadline passed.
func (s *Sequence) drainOne(q queued, deadline time.Time) {
	if !time.Now().Before(deadline) {
		s.metrics.marker(q.kind, markerDropped, q.n)
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	err := s.NotifySubscribers(ctx, q.event)
	cancel()
	s.sent(q, err)
}

// sendMarker passes markers on, again after a failure, until they are sent
// or the stage stops, unless they were rejected: retrying cannot change that.
// The markers behind wait, so they keep their order; while the path is down,
// every marker would fail anyway.
func (s *Sequence) sendMarker(q queued) {
	s.markers.retrying.Store(1)
	defer s.markers.retrying.Store(0)
	backoff := s.markers.backoff
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), markerTimeout)
		err := s.NotifySubscribers(ctx, q.event)
		cancel()
		if err == nil || errors.Is(err, domain.ErrEventRejected) {
			if attempt > 1 && err == nil {
				s.logger.Info("Markers are sent again", slog.Int("attempts", attempt),
					slog.Int("waiting", s.markers.waiting()))
			}
			s.sent(q, err)
			return
		}
		if attempt == 1 {
			s.logger.Warn("Markers cannot be sent, retrying until they are or the stage stops",
				slog.Int("waiting", s.markers.waiting()), slog.Any("error", err))
		}
		select {
		case <-s.markers.stop:
			// Sent once more first while the stage stops.
			s.markers.head = &q
			s.markers.retrying.Store(0)
			return
		case <-time.After(backoff):
		}
		backoff = min(markerBackoffGrowth*backoff, s.markers.maxBackoff)
	}
}

// sent counts markers with the outcome of their last attempt and logs a
// failure.
func (s *Sequence) sent(q queued, err error) {
	if err == nil {
		s.metrics.marker(q.kind, markerSent, q.n)
		return
	}
	s.metrics.marker(q.kind, markerFailed, q.n)
	if q.kind == closeKind {
		s.logger.Warn("Close markers failed, the ends of their epochs stay unchecked",
			slog.Int("epochs", q.n), slog.Any("error", err))
		return
	}
	s.logger.Warn("Burn marker failed, its numbers stay gaps", slog.Any("error", err))
}

// stopMarkers stops the sender and waits for it.
func (s *Sequence) stopMarkers() {
	if s.markers == nil {
		return
	}
	s.markers.stopOnce.Do(func() { close(s.markers.stop) })
	<-s.markers.done
}
