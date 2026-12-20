// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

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
	// DefaultMarkerBatchBytes bounds the encoded size of an event of markers
	// sent together after a failure, unless marker_batch_bytes sets it.
	DefaultMarkerBatchBytes = 1 << 20
	// splitParts is how many parts a rejected batch is split into.
	splitParts = 2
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
	// bytes is the encoded size of event.
	bytes int
}

// markerSender sends markers from a goroutine of its own, so a failed event,
// or one that ends an epoch, does not wait for them.
type markerSender struct {
	queue      chan queued
	stop       chan struct{}
	done       chan struct{}
	stopOnce   sync.Once
	size       int
	queueBytes int
	backoff    time.Duration
	maxBackoff time.Duration
	batchBytes int
	// bytes is the encoded size of the markers waiting, queued or pending.
	bytes atomic.Int64
	// pending holds the markers that failed, retried together in batches
	// until they pass. Only the sender goroutine uses it; pendingLen mirrors
	// its length for the gauge and the bound of the queue.
	pending    []queued
	pendingLen atomic.Int64
}

func newMarkerSender(size, queueBytes, batchBytes int) *markerSender {
	return &markerSender{
		queue:      make(chan queued, size),
		stop:       make(chan struct{}),
		done:       make(chan struct{}),
		size:       size,
		queueBytes: queueBytes,
		backoff:    markerBackoff,
		maxBackoff: maxMarkerBackoff,
		batchBytes: batchBytes,
	}
}

// waiting is the number of events of markers waiting to be sent: queued, and
// failed ones retried.
func (m *markerSender) waiting() int {
	return len(m.queue) + int(m.pendingLen.Load())
}

func (m *markerSender) setPending(pending []queued) {
	m.pending = pending
	m.pendingLen.Store(int64(len(pending)))
}

// collect moves the queued markers to the pending ones, without waiting.
func (m *markerSender) collect() {
	for {
		select {
		case q := <-m.queue:
			m.setPending(append(m.pending, q))
		default:
			return
		}
	}
}

// nextBatch is the length of the batch at the head of pending: at most
// batchBytes, but at least one event of markers.
func (m *markerSender) nextBatch() int {
	size := 0
	for i, q := range m.pending {
		size += q.bytes
		if i > 0 && size > m.batchBytes {
			return i
		}
	}
	return len(m.pending)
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

// queueMarkers queues markers for sending, or drops them if marker_queue
// events or marker_queue_bytes of markers are waiting already, queued or
// retried.
func (s *Sequence) queueMarkers(q queued) {
	q.bytes = proto.Size(q.event.Logs)
	m := s.markers
	if m.waiting() >= m.size {
		s.metrics.marker(q.kind, markerDropped, q.n)
		return
	}
	if total := m.bytes.Add(int64(q.bytes)); m.queueBytes > 0 && total > int64(m.queueBytes) {
		m.bytes.Add(-int64(q.bytes))
		s.metrics.marker(q.kind, markerDropped, q.n)
		return
	}
	select {
	case m.queue <- q:
	default:
		m.bytes.Add(-int64(q.bytes))
		s.metrics.marker(q.kind, markerDropped, q.n)
	}
}

// sendMarkers sends every queued marker on its own while its path works.
// When one fails, it and the markers after it are retried together, in
// batches, until they pass or the stage stops; then the rest is sent once,
// until stopWait passed, and what is left is dropped.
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
			unsent, err := s.sendBatch([]queued{q}, time.Time{})
			if len(unsent) == 0 {
				continue
			}
			s.logger.Warn("Markers cannot be sent, retrying them together until they are or the stage stops",
				slog.Int("waiting", s.markers.waiting()+1), slog.Any("error", err))
			s.markers.setPending(unsent)
			s.retryPending()
		}
	}
}

// retryPending sends the pending markers in batches, again after a wait that
// grows with every failure, until all passed or the stage stops.
func (s *Sequence) retryPending() {
	backoff := s.markers.backoff
	for attempt := 2; ; attempt++ {
		select {
		case <-s.markers.stop:
			return
		case <-time.After(backoff):
		}
		s.markers.collect()
		if s.sendPending(time.Time{}) == nil {
			s.logger.Info("Markers are sent again", slog.Int("attempts", attempt))
			return
		}
		backoff = min(markerBackoffGrowth*backoff, s.markers.maxBackoff)
	}
}

// sendPending sends the pending markers batch by batch and stops at the first
// batch that fails for any reason but a rejection; it and the batches after it
// stay pending. A zero deadline gives every attempt markerTimeout.
func (s *Sequence) sendPending(deadline time.Time) error {
	for len(s.markers.pending) > 0 {
		n := s.markers.nextBatch()
		unsent, err := s.sendBatch(s.markers.pending[:n], deadline)
		s.markers.setPending(slices.Concat(unsent, s.markers.pending[n:]))
		if err != nil {
			return err
		}
	}
	return nil
}

// sendBatch passes the markers of batch on as one event. A rejected batch is
// split in halves, so a marker that cannot pass does not keep the others; a
// rejected single marker counts as failed, retrying cannot change that. It
// returns the markers not sent because their path failed, with the error.
func (s *Sequence) sendBatch(batch []queued, deadline time.Time) ([]queued, error) {
	ctx, cancel := context.WithTimeout(context.Background(), markerTimeout)
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(context.Background(), deadline)
	}
	err := s.NotifySubscribers(ctx, mergeMarkers(batch))
	cancel()
	switch {
	case err == nil:
		for _, q := range batch {
			s.sent(q, nil)
		}
		return nil, nil
	case !errors.Is(err, domain.ErrEventRejected):
		return slices.Clone(batch), err
	case len(batch) == 1:
		s.sent(batch[0], err)
		return nil, nil
	}
	half := len(batch) / splitParts
	if unsent, splitErr := s.sendBatch(batch[:half], deadline); splitErr != nil {
		return slices.Concat(unsent, batch[half:]), splitErr
	}
	return s.sendBatch(batch[half:], deadline)
}

// mergeMarkers returns the markers of batch as one event.
func mergeMarkers(batch []queued) *domain.Event {
	if len(batch) == 1 {
		return batch[0].event
	}
	var resources []*logspb.ResourceLogs
	for _, q := range batch {
		resources = append(resources, q.event.Logs.GetResourceLogs()...)
	}
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: resources}}
}

// drainMarkers sends the pending and the queued markers once, in batches,
// until deadline; markers that fail count as failed, the rest as dropped.
func (s *Sequence) drainMarkers(deadline time.Time) {
	s.markers.collect()
	for len(s.markers.pending) > 0 {
		if !time.Now().Before(deadline) {
			for _, q := range s.markers.pending {
				s.markers.bytes.Add(-int64(q.bytes))
				s.metrics.marker(q.kind, markerDropped, q.n)
			}
			s.markers.setPending(nil)
			return
		}
		n := s.markers.nextBatch()
		batch := s.markers.pending[:n]
		s.markers.setPending(s.markers.pending[n:])
		unsent, err := s.sendBatch(batch, deadline)
		for _, q := range unsent {
			s.sent(q, err)
		}
	}
}

// sent counts markers with the outcome of their last attempt and logs a
// failure.
func (s *Sequence) sent(q queued, err error) {
	s.markers.bytes.Add(-int64(q.bytes))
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
