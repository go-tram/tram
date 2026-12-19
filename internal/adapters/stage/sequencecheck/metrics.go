// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

// meterName names the meter the metrics of the stage are created with.
const meterName = "github.com/go-tram/tram/internal/adapters/stage/sequencecheck"

// stageMetrics are the metrics of one sequence check stage. A counter that
// could not be created stays nil and records nothing. Every series a stage can
// record starts at zero: a series that first appears with its first count,
// e.g. the first lost numbers, would lose that count to rate() and increase().
// Outcomes of a close marker, the values of the outcome label of closes.
const (
	// The marker ended an epoch the check tracks, or saw begin.
	closeChecked = "checked"
	// The marker ended an epoch the check neither saw begin nor saw a
	// number of, e.g. one that began before the check started.
	closeUnchecked = "unchecked"
)

type stageMetrics struct {
	numbers     metric.Int64Counter
	unsequenced metric.Int64Counter
	closes      metric.Int64Counter
	line        string
	node        string
	byOutcome   map[string]metric.AddOption
	reg         metric.Registration
}

func newStageMetrics(meter metric.Meter, line, node string, stats func() (int, int)) *stageMetrics {
	m := &stageMetrics{line: line, node: node, byOutcome: map[string]metric.AddOption{}}
	for _, outcome := range outcomes() {
		m.byOutcome[outcome] = m.with(metrics.LabelOutcome, outcome)
	}
	m.numbers, _ = meter.Int64Counter(
		metrics.Name("stage", Type, "numbers"),
		metric.WithUnit("{number}"),
		metric.WithDescription(
			"Numbers checked, by outcome: ok, reordered, duplicate, lost, late, incomplete or before_start",
		),
	)
	m.unsequenced, _ = meter.Int64Counter(metrics.Name("stage", Type, "unsequenced"),
		metric.WithUnit("{record}"),
		metric.WithDescription("Records without an epoch or number, which the stage cannot check"))
	m.closes, _ = meter.Int64Counter(metrics.Name("stage", Type, "closes"),
		metric.WithUnit("{epoch}"),
		metric.WithDescription("Close markers of the sequence stage by outcome: checked, as they ended an epoch "+
			"the stage tracks, or unchecked"))
	m.zero()
	epochs, errEpochs := meter.Int64ObservableGauge(metrics.Name("stage", Type, "epochs"),
		metric.WithUnit("{epoch}"),
		metric.WithDescription("Epochs the stage tracks"))
	waiting, errWaiting := meter.Int64ObservableGauge(metrics.Name("stage", Type, "waiting"),
		metric.WithUnit("{number}"),
		metric.WithDescription("Numbers missing, or with records missing, within the gap timeout"))
	if errEpochs == nil && errWaiting == nil {
		attrs := metrics.WithNode(line, node)
		m.reg, _ = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
			e, w := stats()
			o.ObserveInt64(epochs, int64(e), attrs)
			o.ObserveInt64(waiting, int64(w), attrs)
			return nil
		}, epochs, waiting)
	}
	return m
}

// zero starts the series of every outcome and of every signal.
func (m *stageMetrics) zero() {
	ctx := context.Background()
	if m.numbers != nil {
		for _, opt := range m.byOutcome {
			m.numbers.Add(ctx, 0, opt)
		}
	}
	if m.unsequenced != nil {
		for _, signal := range []domain.Signal{domain.SignalLogs, domain.SignalMetrics, domain.SignalTraces} {
			m.unsequenced.Add(ctx, 0, m.withSignal(signal))
		}
	}
	if m.closes != nil {
		for _, outcome := range []string{closeChecked, closeUnchecked} {
			m.closes.Add(ctx, 0, m.withCloseOutcome(outcome))
		}
	}
}

func (m *stageMetrics) withCloseOutcome(outcome string) metric.AddOption {
	return m.with(metrics.LabelOutcome, outcome)
}

func (m *stageMetrics) with(key, value string) metric.AddOption {
	return metrics.WithNode(m.line, m.node, attribute.String(key, value))
}

func (m *stageMetrics) withSignal(signal domain.Signal) metric.AddOption {
	return m.with(metrics.LabelSignal, string(signal))
}

func (m *stageMetrics) withOutcome(outcome string) metric.AddOption {
	if opt, ok := m.byOutcome[outcome]; ok {
		return opt
	}
	return m.with(metrics.LabelOutcome, outcome)
}

func (m *stageMetrics) add(ctx context.Context, counter metric.Int64Counter, n int, opt metric.AddOption) {
	if counter != nil && n > 0 {
		counter.Add(ctx, int64(n), opt)
	}
}

func (m *stageMetrics) stop() {
	if m.reg != nil {
		_ = m.reg.Unregister()
	}
}
