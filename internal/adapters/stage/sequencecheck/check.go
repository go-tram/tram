// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package sequencecheck is the sequence check stage: it reads the numbers the
// sequence stage wrote and counts, per epoch, the numbers that arrived in
// order, reordered, twice, late or not at all. It passes every event on
// unchanged and records what it saw only once the event was passed on, so a
// redelivery after a failed sink is no duplicate.
//
// An epoch is checked from its first number if the stage saw it begin, by the
// time of its UUIDv7, else from the first number the stage sees of it. A
// close marker of the sequence stage ends an epoch: every number up to its
// last is expected. A number missing for longer than the gap timeout counts
// as lost and is logged with its epoch and, if a key expression is set, its
// key. The stage has to see every event of an epoch: several instances of a
// line each see a part and report the rest as lost.
package sequencecheck

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/adapters/celentry"
	"github.com/go-tram/tram/internal/adapters/stage/base"
	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/core/domain"
)

const Type = "sequence_check"

// Defaults of the spec. The attribute names default to those the sequence
// stage writes.
const (
	defaultGapTimeout = 5 * time.Minute
)

// Bounds of how often the stage looks for numbers that waited too long.
const (
	minSweep = 100 * time.Millisecond
	maxSweep = 10 * time.Second
)

var ErrInvalidSpec = errors.New("invalid sequence check spec")

type Check struct {
	*base.Stage[Spec]

	epochAttr, numberAttr, countAttr string
	burnedAttr, lastAttr             string
	programs                         celentry.Programs
	keyLogs, keyMetrics, keyTraces   bool

	tracker *tracker
	metrics *stageMetrics
	logger  *slog.Logger
	now     func() time.Time

	stop     chan struct{}
	stopOnce sync.Once
	// done is closed when the sweeper returns; nil without a sweeper.
	done chan struct{}
}

// New creates the sequence check stage of the line named line, with its
// metrics from provider.
func New(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line string,
) (*Check, error) {
	c, err := newCheck(stage, validator, logger, provider, line, time.Now)
	if err != nil {
		return nil, err
	}
	c.done = make(chan struct{})
	go c.sweepEvery(sweepInterval(c.tracker.gapTimeout))
	return c, nil
}

func newCheck(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line string,
	now func() time.Time,
) (*Check, error) {
	b, err := base.New[Spec](stage.Name, stage.From, stage.Spec, validator)
	if err != nil {
		return nil, err
	}
	spec := b.Spec()
	c := &Check{
		Stage:      b,
		epochAttr:  cmp.Or(spec.EpochAttr, sequence.DefaultEpochAttr),
		numberAttr: cmp.Or(spec.NumberAttr, sequence.DefaultNumberAttr),
		countAttr:  cmp.Or(spec.CountAttr, sequence.DefaultCountAttr),
		burnedAttr: cmp.Or(spec.BurnedAttr, sequence.DefaultBurnedAttr),
		lastAttr:   cmp.Or(spec.LastAttr, sequence.DefaultLastAttr),
		keyLogs:    spec.Key.Logs != "",
		keyMetrics: spec.Key.Metrics != "",
		keyTraces:  spec.Key.Traces != "",
		logger:     logger.With(slog.String("stage", stage.Name)),
		now:        now,
		stop:       make(chan struct{}),
	}
	if !distinct(c.epochAttr, c.numberAttr, c.countAttr, c.burnedAttr, c.lastAttr) {
		return nil, fmt.Errorf("%w: epoch_attr, number_attr, count_attr, burned_attr and last_attr must differ",
			ErrInvalidSpec)
	}
	gapTimeout := defaultGapTimeout
	if spec.GapTimeout != "" {
		if gapTimeout, err = time.ParseDuration(spec.GapTimeout); err != nil || gapTimeout <= 0 {
			return nil, fmt.Errorf("%w: gap_timeout %q", ErrInvalidSpec, spec.GapTimeout)
		}
	}
	idleTTL, err := time.ParseDuration(cmp.Or(spec.IdleTTL, "0s"))
	if err != nil || idleTTL < 0 {
		return nil, fmt.Errorf("%w: idle_ttl %q", ErrInvalidSpec, spec.IdleTTL)
	}
	if c.programs, err = celentry.Compile(celentry.Expressions{
		Logs: spec.Key.Logs, Metrics: spec.Key.Metrics, Traces: spec.Key.Traces,
	}); err != nil {
		return nil, fmt.Errorf("%w: key: %w", ErrInvalidSpec, err)
	}
	c.tracker = newTracker(gapTimeout, idleTTL, now())
	c.metrics = newStageMetrics(provider.Meter(meterName), line, stage.Name, c.tracker.stats)
	return c, nil
}

// Notify passes the event on unchanged and, once it was passed on, records
// its numbers.
func (c *Check) Notify(ctx context.Context, event *domain.Event) error {
	if err := c.NotifySubscribers(ctx, event); err != nil {
		return err
	}
	seen := newSeen()
	if event.Logs != nil {
		c.readLogs(seen, event.Logs)
	}
	if event.Metrics != nil {
		c.readMetrics(seen, event.Metrics)
	}
	if event.Traces != nil {
		c.readTraces(seen, event.Traces)
	}
	for signal, n := range seen.unsequenced {
		c.metrics.add(ctx, c.metrics.unsequenced, n, c.metrics.withSignal(signal))
	}
	if len(seen.arrivals) > 0 {
		counts, gaps := c.tracker.observe(c.now(), seen.list())
		c.report(ctx, counts, gaps)
	}
	if len(seen.closes) > 0 {
		counts, gaps, checked := c.tracker.close(c.now(), seen.closings())
		c.metrics.add(ctx, c.metrics.closes, checked, c.metrics.withCloseOutcome(closeChecked))
		c.metrics.add(ctx, c.metrics.closes, len(seen.closes)-checked, c.metrics.withCloseOutcome(closeUnchecked))
		c.report(ctx, counts, gaps)
	}
	return nil
}

func (c *Check) Stop() error {
	c.stopOnce.Do(func() {
		close(c.stop)
	})
	if c.done != nil {
		<-c.done
	}
	c.metrics.stop()
	return c.Stage.Stop()
}

// Sweep settles the numbers that waited longer than the gap timeout.
func (c *Check) sweep(ctx context.Context) {
	counts, gaps := c.tracker.sweep(c.now())
	c.report(ctx, counts, gaps)
}

func (c *Check) sweepEvery(interval time.Duration) {
	defer close(c.done)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-ticker.C:
			c.sweep(context.Background())
		}
	}
}

func (c *Check) report(ctx context.Context, counts map[string]int, gaps []gap) {
	for outcome, n := range counts {
		c.metrics.add(ctx, c.metrics.numbers, n, c.metrics.withOutcome(outcome))
	}
	for _, g := range gaps {
		attrs := []any{
			slog.String("epoch", g.epoch), slog.Int64("from", g.from), slog.Int64("to", g.to),
			slog.Int64("numbers", g.to-g.from+1),
		}
		if g.key != "" {
			attrs = append(attrs, slog.String("key", g.key))
		}
		switch g.outcome {
		case outcomeLost:
			c.logger.WarnContext(ctx, "Numbers lost", attrs...)
		case outcomeIncomplete:
			c.logger.WarnContext(ctx, "Numbers incomplete, records missing", attrs...)
		}
	}
}

// sweepInterval returns how often to sweep for a gap timeout: often enough to
// report a gap soon after its timeout, but not more often than needed.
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

func sweepInterval(gapTimeout time.Duration) time.Duration {
	return min(max(gapTimeout/4, minSweep), maxSweep) //nolint:mnd // A quarter of the timeout.
}
