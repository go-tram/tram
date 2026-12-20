// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap

import (
	"context"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

// meterName names the meter the metrics of the stage are created with, from
// the meter provider its factory passes, which serves them on /metrics in the
// Prometheus format like the core's metrics.
const meterName = "github.com/go-tram/tram/internal/adapters/stage/valuemap"

// The groups of the stage's own metrics.
const (
	// GroupLookups are the lookup outcomes and values, counted per record.
	GroupLookups = "lookups"
	// GroupTables are the state of the table: size, staleness, connection
	// and updates.
	GroupTables = "tables"
)

// MetricGroups are the groups of the stage's own metrics, all off by default.
func MetricGroups() domain.MetricGroups {
	return domain.MetricGroups{GroupLookups: false, GroupTables: false}
}

// Outcomes of a lookup, in the order of their counters. A miss is a defined
// state, not an error: the record receives the default value.
const (
	outcomeMapped = iota
	outcomeMissingAttr
	outcomeNoEntry
	outcomeCount
)

// counterValues is the counter of the values written, after the outcomes.
const counterValues = outcomeCount

const signalCount = 3

// signalCounts accumulates the lookups of one event per signal, so the
// metrics record once per event instead of once per record.
type signalCounts struct {
	outcomes [outcomeCount]int64
	// values counts the copies written: one per value of a mapped record, one
	// for a record that received the default.
	values int64
}

func (c *signalCounts) add(outcome, values int) {
	c.outcomes[outcome]++
	c.values += int64(values)
}

type lookupCounts [signalCount]signalCounts

// lookupMetrics holds the counters of the lookups of a stage, enabled by the
// line's metrics.lookups. The zero value records nothing.
type lookupMetrics struct {
	counters [outcomeCount + 1]metric.Int64Counter
	// options holds the add options per signal: line, node and signal.
	options [signalCount][]metric.AddOption
}

func newLookupMetrics(line domain.LineContext, node string, meter metric.Meter) lookupMetrics {
	names := [outcomeCount + 1]string{"mapped", "lookup_missing_attr", "lookup_no_entry", "values"}
	descriptions := [outcomeCount + 1]string{
		"Records whose source value the table maps, which received the mapped values",
		"Records without the source attribute, which received the default value",
		"Records whose source value has no table entry, which received the default value",
		"Records the stage passed on: one per value of a mapped record, one per record with the default value",
	}
	var m lookupMetrics
	for i := range names {
		counter, err := meter.Int64Counter(
			metrics.Name("stage", Type, names[i]),
			metric.WithUnit("{record}"),
			metric.WithDescription(descriptions[i]),
		)
		if err != nil {
			return lookupMetrics{}
		}
		m.counters[i] = counter
	}
	for signal, sig := range [signalCount]domain.Signal{domain.SignalLogs, domain.SignalMetrics, domain.SignalTraces} {
		m.options[signal] = []metric.AddOption{
			metrics.WithNode(line, node, attribute.String(metrics.LabelSignal, string(sig))),
		}
	}
	return m
}

func (m lookupMetrics) enabled() bool {
	return m.counters[outcomeMapped] != nil
}

func (m lookupMetrics) record(ctx context.Context, counts *lookupCounts) {
	for signal := range signalCount {
		counted := &counts[signal]
		for outcome := range outcomeCount {
			m.add(ctx, outcome, signal, counted.outcomes[outcome])
		}
		m.add(ctx, counterValues, signal, counted.values)
	}
}

func (m lookupMetrics) add(ctx context.Context, counter, signal int, n int64) {
	if n > 0 {
		m.counters[counter].Add(ctx, n, m.options[signal]...)
	}
}

// registerTableMetrics reports the state of t, enabled by the line's
// metrics.tables, until the returned registration is unregistered. It returns
// nil when the instruments cannot be created.
func registerTableMetrics(line domain.LineContext, node string, meter metric.Meter, t table.Table) metric.Registration {
	keys, errKeys := meter.Int64ObservableGauge(metrics.Name("stage", Type, "table", "keys"),
		metric.WithUnit("{key}"), metric.WithDescription("Keys the local copy of the table holds"))
	values, errValues := meter.Int64ObservableGauge(metrics.Name("stage", Type, "table", "values"),
		metric.WithUnit("{value}"), metric.WithDescription("Values of all keys of the local copy of the table"))
	staleness, errStaleness := meter.Float64ObservableGauge(metrics.Name("stage", Type, "table", "staleness"),
		metric.WithUnit("s"),
		metric.WithDescription("Time since the local copy of the table was last known to be complete and current"))
	connected, errConnected := meter.Int64ObservableGauge(metrics.Name("stage", Type, "table", "connected"),
		metric.WithUnit("1"),
		metric.WithDescription("1 while the table is connected to where it is kept, 0 otherwise"))
	updates, errUpdates := meter.Int64ObservableCounter(
		metrics.Name("stage", Type, "table", "updates"),
		metric.WithUnit("{update}"),
		metric.WithDescription(
			"Updates applied to the local copy of the table: put and delete per value, resync per reload",
		),
	)
	for _, err := range []error{errKeys, errValues, errStaleness, errConnected, errUpdates} {
		if err != nil {
			return nil
		}
	}

	common := metrics.WithNode(line, node)
	opOption := func(op string) metric.ObserveOption {
		return metrics.WithNode(line, node, attribute.String(metrics.LabelOp, op))
	}
	puts, deletes, resyncs := opOption("put"), opOption("delete"), opOption("resync")

	registration, err := meter.RegisterCallback(func(_ context.Context, o metric.Observer) error {
		stats := t.Stats()
		o.ObserveInt64(keys, int64(stats.Keys), common)
		o.ObserveInt64(values, int64(stats.Values), common)
		if !stats.Synced.IsZero() {
			o.ObserveFloat64(staleness, time.Since(stats.Synced).Seconds(), common)
		}
		isConnected := int64(0)
		if stats.Connected {
			isConnected = 1
		}
		o.ObserveInt64(connected, isConnected, common)
		o.ObserveInt64(updates, stats.Puts, puts)
		o.ObserveInt64(updates, stats.Deletes, deletes)
		o.ObserveInt64(updates, stats.Resyncs, resyncs)
		return nil
	}, keys, values, staleness, connected, updates)
	if err != nil {
		return nil
	}
	return registration
}
