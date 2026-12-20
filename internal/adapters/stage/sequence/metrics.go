// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

// meterName names the meter the metrics of the stage are created with.
const meterName = "github.com/go-tram/tram/internal/adapters/stage/sequence"

// The groups of the stage's own metrics.
const (
	// GroupNumbers are the numbers given and burned and the records left
	// unnumbered.
	GroupNumbers = "numbers"
	// GroupMarkers are the burn and close markers by outcome.
	GroupMarkers = "markers"
	// GroupKeys are the keys counted and the counters forgotten.
	GroupKeys = "keys"
)

// MetricGroups are the groups of the stage's own metrics, all off by default:
// they explain what a sequence check counts, the evidence is the check's.
func MetricGroups() domain.MetricGroups {
	return domain.MetricGroups{GroupNumbers: false, GroupMarkers: false, GroupKeys: false}
}

// stageMetrics are the metrics of one sequence stage. A counter that could
// not be created stays nil and records nothing. Every series a stage can
// record starts at zero: a series that first appears with its first count
// would lose that count to rate() and increase().
type stageMetrics struct {
	numbers   metric.Int64Counter
	burned    metric.Int64Counter
	unkeyed   metric.Int64Counter
	evictions metric.Int64Counter
	markers   metric.Int64Counter
	closes    metric.Int64Counter
	line      domain.LineContext
	node      string
	reg       metric.Registration
	queueReg  metric.Registration
}

func newStageMetrics(
	groups metrics.Groups,
	line domain.LineContext, node string,
	signals []domain.Signal,
	keys func() int,
	waiting func() int,
	burnMarkers, closeMarkers bool,
) *stageMetrics {
	m := &stageMetrics{line: line, node: node}
	meter := groups.Meter(GroupNumbers)
	m.numbers, _ = meter.Int64Counter(metrics.Name("stage", Type, "numbers"),
		metric.WithUnit("{number}"),
		metric.WithDescription("Numbers the stage assigned: one per event and key"))
	m.burned, _ = meter.Int64Counter(metrics.Name("stage", Type, "burned"),
		metric.WithUnit("{number}"),
		metric.WithDescription("Numbers assigned to events that failed after the stage, which a check sees as gaps"))
	m.unkeyed, _ = meter.Int64Counter(metrics.Name("stage", Type, "unkeyed"),
		metric.WithUnit("{record}"),
		metric.WithDescription("Records passed on unnumbered because their key is empty"))
	meter = groups.Meter(GroupKeys)
	m.evictions, _ = meter.Int64Counter(metrics.Name("stage", Type, "evictions"),
		metric.WithUnit("{key}"),
		metric.WithDescription("Counters forgotten, by idle_ttl or max_keys; their keys start a new epoch"))
	if burnMarkers {
		m.markers, _ = groups.Meter(GroupMarkers).Int64Counter(metrics.Name("stage", Type, "burn_markers"),
			metric.WithUnit("{event}"),
			metric.WithDescription("Burn markers by outcome: sent, failed after retries, or dropped "+
				"because the queue was full or the stage stopped"))
	}
	if closeMarkers {
		m.closes, _ = groups.Meter(GroupMarkers).Int64Counter(metrics.Name("stage", Type, "close_markers"),
			metric.WithUnit("{epoch}"),
			metric.WithDescription("Close markers by outcome, one per epoch: sent, failed after retries, or "+
				"dropped because the queue was full or the stage stopped"))
	}
	m.zero(signals)
	gauge, err := meter.Int64ObservableGauge(metrics.Name("stage", Type, "keys"),
		metric.WithUnit("{key}"),
		metric.WithDescription("Keys the stage counts"))
	if err == nil {
		attrs := metrics.WithNode(line, node)
		m.reg, _ = meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
			o.ObserveInt64(gauge, int64(keys()), attrs)
			return nil
		}, gauge)
	}
	if waiting != nil {
		markerMeter := groups.Meter(GroupMarkers)
		queued, queuedErr := markerMeter.Int64ObservableGauge(metrics.Name("stage", Type, "markers_queued"),
			metric.WithUnit("{event}"),
			metric.WithDescription("Events of burn or close markers waiting to be sent, the one being retried "+
				"included; it grows while their path is down"))
		if queuedErr == nil {
			attrs := metrics.WithNode(line, node)
			m.queueReg, _ = markerMeter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
				o.ObserveInt64(queued, int64(waiting()), attrs)
				return nil
			}, queued)
		}
	}
	return m
}

// zero starts the series of the keyed signals, of both eviction reasons and
// of every marker outcome.
func (m *stageMetrics) zero(signals []domain.Signal) {
	ctx := context.Background()
	for _, signal := range signals {
		opt := m.withSignal(signal)
		for _, counter := range []metric.Int64Counter{m.numbers, m.burned, m.unkeyed} {
			if counter != nil {
				counter.Add(ctx, 0, opt)
			}
		}
	}
	if m.evictions != nil {
		for _, reason := range []string{evictIdle, evictMaxKeys} {
			m.evictions.Add(ctx, 0, m.with(metrics.LabelOp, reason))
		}
	}
	for _, counter := range []metric.Int64Counter{m.markers, m.closes} {
		if counter != nil {
			for _, outcome := range markerOutcomes() {
				counter.Add(ctx, 0, m.with(metrics.LabelOutcome, outcome))
			}
		}
	}
}

// marker counts n markers of kind with their outcome.
func (m *stageMetrics) marker(kind markerKind, outcome string, n int) {
	counter := m.markers
	if kind == closeKind {
		counter = m.closes
	}
	m.add(context.Background(), counter, n, m.with(metrics.LabelOutcome, outcome))
}

func (m *stageMetrics) withSignal(signal domain.Signal) metric.AddOption {
	return m.with(metrics.LabelSignal, string(signal))
}

func (m *stageMetrics) with(key, value string) metric.AddOption {
	return metrics.WithNode(m.line, m.node, attribute.String(key, value))
}

func (m *stageMetrics) add(ctx context.Context, counter metric.Int64Counter, n int, opt metric.AddOption) {
	if counter != nil && n > 0 {
		counter.Add(ctx, int64(n), opt)
	}
}

func (m *stageMetrics) evicted(reason string, n int) {
	m.add(context.Background(), m.evictions, n, m.with(metrics.LabelOp, reason))
}

func (m *stageMetrics) stop() {
	if m.queueReg != nil {
		_ = m.queueReg.Unregister()
	}
	if m.reg != nil {
		_ = m.reg.Unregister()
	}
}
