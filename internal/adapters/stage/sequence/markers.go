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
	"time"

	"github.com/go-tram/tram/internal/adapters/otlpcopy"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
)

// Sending of burn and close markers. A burn marker that cannot be sent is
// dropped: its numbers stay gaps, so a loss is never taken for a burn.
const (
	// markerQueue bounds the markers waiting to be sent.
	markerQueue = 1024
	// markerAttempts is how often a marker is sent before it is dropped.
	markerAttempts = 3
	// markerTimeout bounds one attempt.
	markerTimeout = 10 * time.Second
	// markerBackoff is the wait before the second attempt, doubled before
	// every further one.
	markerBackoff = time.Second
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
	queue    chan queued
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
	backoff  time.Duration
}

func newMarkerSender() *markerSender {
	return &markerSender{
		queue:   make(chan queued, markerQueue),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
		backoff: markerBackoff,
	}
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

// drainMarkers sends every queued marker once, until deadline, and drops the
// rest.
func (s *Sequence) drainMarkers(deadline time.Time) {
	for {
		select {
		case q := <-s.markers.queue:
			if !time.Now().Before(deadline) {
				s.metrics.marker(q.kind, markerDropped, q.n)
				continue
			}
			ctx, cancel := context.WithDeadline(context.Background(), deadline)
			err := s.NotifySubscribers(ctx, q.event)
			cancel()
			s.sent(q, err)
		default:
			return
		}
	}
}

// sendMarker passes markers on, again after a failure, unless it was
// rejected: retrying cannot change that.
func (s *Sequence) sendMarker(q queued) {
	backoff := s.markers.backoff
	var err error
	for attempt := range markerAttempts {
		if attempt > 0 {
			select {
			case <-s.markers.stop:
				// Sent once more while the stage stops, if there is room.
				s.queueMarkers(q)
				return
			case <-time.After(backoff):
			}
			backoff *= 2
		}
		ctx, cancel := context.WithTimeout(context.Background(), markerTimeout)
		err = s.NotifySubscribers(ctx, q.event)
		cancel()
		if err == nil || errors.Is(err, domain.ErrEventRejected) {
			break
		}
	}
	s.sent(q, err)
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
