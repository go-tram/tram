// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package sequence is the sequence stage: it numbers the events per key, so a
// sequence check stage further down, or any consumer, can detect lost,
// duplicated and reordered events. A CEL expression per signal returns the
// key of each record, e.g. its tenant. Every event receives one number per
// signal and key it holds, written to all its records of that key together
// with the epoch and the number of records of the key in the event.
//
// The counter of a key starts at 1 in an epoch of its own, a UUIDv7 created
// with the counter: when the key is seen first, after a restart, or after the
// counter was forgotten. Several instances of a line count independently, each
// in epochs of its own, so a consumer tracks every epoch on its own.
package sequence

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/adapters/celentry"
	"github.com/go-tram/tram/internal/adapters/stage/base"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

const Type = "sequence"

// burnSample is the number of numbers a warning about burned numbers lists.
const burnSample = 5

type Sequence struct {
	*base.Stage[Spec]

	programs                         celentry.Programs
	keyLogs, keyMetrics, keyTraces   bool
	epochAttr, numberAttr, countAttr string
	burnedAttr, closedAttr           string
	counters                         *counters
	// markers sends burn and close markers; nil without either.
	markers *markerSender
	// burning and closing tell whether the stage sends burn and close
	// markers.
	burning, closing bool
	metrics          *stageMetrics
	logger           *slog.Logger
	now              func() time.Time
	// inflight counts the events being passed on, which a stop waits for.
	inflight atomic.Int64
	stopOnce sync.Once
}

// New creates the sequence stage of the line named line, with its metrics
// from provider.
func New(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line domain.LineContext,
) (*Sequence, error) {
	return newSequence(stage, validator, logger, provider, line, time.Now)
}

func newSequence(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line domain.LineContext,
	now func() time.Time,
) (*Sequence, error) {
	b, err := base.New[Spec](stage.Name, stage.From, stage.Spec, validator)
	if err != nil {
		return nil, err
	}
	spec := b.Spec()
	s := &Sequence{
		Stage:      b,
		keyLogs:    spec.Key.Logs != "",
		keyMetrics: spec.Key.Metrics != "",
		keyTraces:  spec.Key.Traces != "",
		epochAttr:  cmp.Or(spec.EpochAttr, DefaultEpochAttr),
		numberAttr: cmp.Or(spec.NumberAttr, DefaultNumberAttr),
		countAttr:  cmp.Or(spec.CountAttr, DefaultCountAttr),
		burnedAttr: cmp.Or(spec.BurnedAttr, DefaultBurnedAttr),
		closedAttr: cmp.Or(spec.ClosedAttr, DefaultClosedAttr),
		burning:    spec.BurnMarkers,
		closing:    spec.CloseMarkers,
		logger:     logger.With(slog.String("stage", stage.Name)),
		now:        now,
	}
	if !distinct(s.epochAttr, s.numberAttr, s.countAttr, s.burnedAttr, s.closedAttr) {
		return nil, fmt.Errorf("%w: epoch_attr, number_attr, count_attr, burned_attr and closed_attr must differ",
			ErrInvalidSpec)
	}
	if spec.BurnMarkers && !s.keyLogs {
		return nil, fmt.Errorf("%w: burn_markers needs key.logs, only logs get markers", ErrInvalidSpec)
	}
	if spec.CloseMarkers && !s.keyLogs {
		return nil, fmt.Errorf("%w: close_markers needs key.logs, only logs get markers", ErrInvalidSpec)
	}
	idleTTL, err := time.ParseDuration(cmp.Or(spec.IdleTTL, "0s"))
	if err != nil || idleTTL < 0 {
		return nil, fmt.Errorf("%w: idle_ttl %q", ErrInvalidSpec, spec.IdleTTL)
	}
	s.programs, err = celentry.Compile(celentry.Expressions{
		Logs: spec.Key.Logs, Metrics: spec.Key.Metrics, Traces: spec.Key.Traces,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: key: %w", ErrInvalidSpec, err)
	}

	// The counters report evictions only from assign, once the metrics exist.
	s.counters = newCounters(idleTTL, spec.MaxKeys, now, func() string { return uuid.NewV7().String() }, s.evicted)
	var waiting func() int
	if spec.BurnMarkers || spec.CloseMarkers {
		s.markers = newMarkerSender(cmp.Or(spec.MarkerQueue, DefaultMarkerQueue), spec.MarkerQueueBytes,
			cmp.Or(spec.MarkerBatchBytes, DefaultMarkerBatchBytes))
		waiting = s.markers.waiting
	}
	s.metrics = newStageMetrics(metrics.NewGroups(provider, meterName, MetricGroups(), stage.Metrics),
		line, stage.Name, s.keyedSignals(), s.counters.len, waiting, spec.BurnMarkers, spec.CloseMarkers)
	if s.markers != nil {
		go s.sendMarkers()
	}
	return s, nil
}

// Notify passes on a copy of the event whose keyed records carry their
// numbers. It does not modify the event; it is shared with sibling branches.
func (s *Sequence) Notify(ctx context.Context, event *domain.Event) error {
	s.inflight.Add(1)
	defer s.inflight.Add(-1)
	var logs, metrics, traces *keyed
	var err error
	if s.keyLogs && event.Logs != nil {
		if logs, err = s.keysOfLogs(event.Logs); err != nil {
			return reject(err)
		}
	}
	if s.keyMetrics && event.Metrics != nil {
		if metrics, err = s.keysOfMetrics(event.Metrics); err != nil {
			return reject(err)
		}
	}
	if s.keyTraces && event.Traces != nil {
		if traces, err = s.keysOfTraces(event.Traces); err != nil {
			return reject(err)
		}
	}

	out := *event
	if logs.assign(ctx, s) {
		out.Logs = s.numberLogs(event.Logs, logs)
		if s.closing {
			s.rememberTemplates(event.Logs, logs)
		}
	}
	if metrics.assign(ctx, s) {
		out.Metrics = s.numberMetrics(event.Metrics, metrics)
	}
	if traces.assign(ctx, s) {
		out.Traces = s.numberTraces(event.Traces, traces)
	}

	if err = s.NotifySubscribers(ctx, &out); err != nil {
		s.failed(ctx, err, event, logs, metrics, traces)
		return err
	}
	return nil
}

// failed burns the numbers of an event that failed after the stage and, with
// burn_markers, queues the markers of its log numbers.
func (s *Sequence) failed(ctx context.Context, err error, event *domain.Event, logs, metrics, traces *keyed) {
	s.burn(ctx, err, []*keyed{logs, metrics, traces})
	if !s.burning {
		return
	}
	if markers := s.burnMarkers(event.Logs, logs); markers != nil {
		s.queueMarkers(queued{event: markers, kind: burnKind, n: 1})
	}
}

// keyedSignals returns the signals the stage numbers.
func (s *Sequence) keyedSignals() []domain.Signal {
	var signals []domain.Signal
	if s.keyLogs {
		signals = append(signals, domain.SignalLogs)
	}
	if s.keyMetrics {
		signals = append(signals, domain.SignalMetrics)
	}
	if s.keyTraces {
		signals = append(signals, domain.SignalTraces)
	}
	return signals
}

// Stop waits for the events still passed on, sends the queued markers and,
// with close_markers, the close markers of every epoch; the stage's children
// are stopped after it.
func (s *Sequence) Stop() error {
	s.stopOnce.Do(func() {
		if s.markers == nil {
			return
		}
		s.awaitInflight(time.Now().Add(stopWait))
		s.stopMarkers()
		if s.closing {
			s.closeAll()
		}
	})
	s.metrics.stop()
	return s.Stage.Stop()
}

// keyValues returns the stage's attributes for a. All records of a key in an
// event share them: attributes are replaced, never changed, by the stages.
func (s *Sequence) keyValues(a assignment, count int) []*commonpb.KeyValue {
	return []*commonpb.KeyValue{
		{Key: s.epochAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: a.epoch}}},
		{Key: s.numberAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: a.number}}},
		{Key: s.countAttr, Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(count)}}},
	}
}

// attributes returns own without the stage's attributes, followed by kvs. An
// earlier burned attribute goes too: a record numbered anew is no marker.
func (s *Sequence) attributes(own, kvs []*commonpb.KeyValue) []*commonpb.KeyValue {
	out := make([]*commonpb.KeyValue, 0, len(own)+len(kvs))
	for _, kv := range own {
		switch kv.GetKey() {
		case s.epochAttr, s.numberAttr, s.countAttr, s.burnedAttr, s.closedAttr:
		default:
			out = append(out, kv)
		}
	}
	return append(out, kvs...)
}

// burn reports the numbers of an event that failed after the stage: a check
// sees them as gaps, though the event was not lost but rejected or failed.
func (s *Sequence) burn(ctx context.Context, err error, all []*keyed) {
	total := 0
	var sample []string
	for _, k := range all {
		if k == nil {
			continue
		}
		total += len(k.numbers)
		s.metrics.add(ctx, s.metrics.burned, len(k.numbers), s.metrics.withSignal(k.signal))
		for i, a := range k.numbers {
			if len(sample) == burnSample {
				break
			}
			sample = append(sample, fmt.Sprintf("%s %s #%d", k.distinct[i], a.epoch, a.number))
		}
	}
	if total > 0 {
		s.logger.WarnContext(ctx, "Event failed after it was numbered, its numbers appear as gaps",
			slog.Int("numbers", total), slog.Any("sample", sample), slog.Any("error", err))
	}
}

// distinct reports whether no two names are the same.
func distinct(names ...string) bool {
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if _, ok := seen[name]; ok {
			return false
		}
		seen[name] = struct{}{}
	}
	return true
}

func reject(err error) error {
	return domain.Rejectf("key: %w", err)
}
