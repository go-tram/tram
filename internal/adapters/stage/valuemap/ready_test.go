// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap_test

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
)

// fakeTable is a table that becomes ready when the test says so.
type fakeTable struct {
	mu      sync.Mutex
	started bool
	closed  bool
	ready   chan struct{}
	entries map[string][]string
}

func newFakeTable(entries map[string][]string) *fakeTable {
	return &fakeTable{ready: make(chan struct{}), entries: entries}
}

func (f *fakeTable) Start() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.started = true
}

func (f *fakeTable) Ready() <-chan struct{} { return f.ready }

func (f *fakeTable) Lookup(key string) ([]string, bool) {
	values := f.entries[key]
	return values, len(values) > 0
}

func (f *fakeTable) Stats() table.Stats {
	return table.Stats{Keys: len(f.entries), Values: 1, Synced: time.Now(), Connected: true, Puts: 2, Resyncs: 1}
}

func (f *fakeTable) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}

func (f *fakeTable) state() (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.started, f.closed
}

type fakeDriver struct{ table *fakeTable }

func (d fakeDriver) Open(map[string]any, *slog.Logger) (table.Table, error) { return d.table, nil }

func fakeStage(
	t *testing.T,
	tbl *fakeTable,
	readyTimeout string,
	provider metric.MeterProvider,
	metrics domain.ComponentMetrics,
) (*valuemap.ValueMap, *capture) {
	t.Helper()
	spec := map[string]any{
		"source_attr": "team", "target_attr": teamIDKey, "default": "unknown",
		"driver": "fake", "fake": map[string]any{},
	}
	if readyTimeout != "" {
		spec["ready_timeout"] = readyTimeout
	}
	s, err := valuemap.NewWithDrivers(
		domain.StageSpec{Name: "mapper", From: "source", Spec: spec, Metrics: metrics},
		validator.New(), slog.Default(), provider,
		domain.LineContext{Name: "telemetry"},
		driver.Set[table.Driver]{"fake": fakeDriver{table: tbl}},
	)
	require.NoError(t, err)
	c := &capture{}
	require.NoError(t, s.Subscribe(c))
	t.Cleanup(func() { _ = s.Stop() })
	return s, c
}

func TestTableIsNotStartedByNew(t *testing.T) {
	t.Parallel()

	tbl := newFakeTable(nil)
	s, _ := fakeStage(t, tbl, "", otel.GetMeterProvider(), nil)
	started, _ := tbl.state()
	assert.False(t, started, "a stage created only to validate a line does not load its table")

	require.NoError(t, s.Stop())
	started, closed := tbl.state()
	assert.False(t, started)
	assert.True(t, closed)
}

func TestReadyWaitsForTheTable(t *testing.T) {
	t.Parallel()

	tbl := newFakeTable(map[string][]string{team0: {"a"}})
	s, _ := fakeStage(t, tbl, "", otel.GetMeterProvider(), nil)

	result := make(chan error, 1)
	go func() { result <- s.Ready(t.Context()) }()

	select {
	case err := <-result:
		t.Fatalf("Ready returned before the table was ready: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	started, _ := tbl.state()
	assert.True(t, started, "Ready starts loading the table")

	close(tbl.ready)
	require.NoError(t, <-result)
	require.NoError(t, s.Ready(t.Context()), "a ready stage stays ready")
}

func TestReadyTimesOut(t *testing.T) {
	t.Parallel()

	s, _ := fakeStage(t, newFakeTable(nil), "20ms", otel.GetMeterProvider(), nil)
	require.ErrorIs(t, s.Ready(t.Context()), valuemap.ErrTableNotReady)
}

func TestStopEndsTheWaitForReady(t *testing.T) {
	t.Parallel()

	s, _ := fakeStage(t, newFakeTable(nil), "", otel.GetMeterProvider(), nil)
	result := make(chan error, 1)
	go func() { result <- s.Ready(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	require.NoError(t, s.Stop())
	select {
	case err := <-result:
		require.ErrorIs(t, err, valuemap.ErrStopped)
	case <-time.After(time.Second):
		t.Fatal("Stop did not end the wait")
	}
}

func TestNotifyWaitsForTheTable(t *testing.T) {
	t.Parallel()

	tbl := newFakeTable(map[string][]string{team0: {"a", "b"}})
	s, out := fakeStage(t, tbl, "", otel.GetMeterProvider(), nil)

	result := make(chan error, 1)
	go func() {
		result <- s.Notify(t.Context(), logs([]*logspb.LogRecord{record(stringAttr("team", team0))}))
	}()
	time.Sleep(20 * time.Millisecond)
	close(tbl.ready)
	require.NoError(t, <-result)

	require.Len(t, out.events, 1)
	records := out.events[0].Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
	assert.Equal(t, []string{"a", "b"}, targets(records),
		"an event that arrives before the table is ready is mapped with the loaded table, not the default")
}

func TestNotifyFailsWhenTheTableIsNotReady(t *testing.T) {
	t.Parallel()

	s, out := fakeStage(t, newFakeTable(nil), "20ms", otel.GetMeterProvider(), nil)
	err := s.Notify(t.Context(), logs([]*logspb.LogRecord{record(stringAttr("team", team0))}))
	require.ErrorIs(t, err, valuemap.ErrTableNotReady)
	require.NotErrorIs(t, err, domain.ErrEventRejected, "the event can be retried")
	assert.Empty(t, out.events)
}

// collect returns the data points of every metric of reader by name.
func collect(t *testing.T, reader *sdkmetric.ManualReader) map[string]metricdata.Aggregation {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	byName := map[string]metricdata.Aggregation{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			byName[m.Name] = m.Data
		}
	}
	return byName
}

func newReader(t *testing.T) (*sdkmetric.ManualReader, *sdkmetric.MeterProvider) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })
	return reader, provider
}

func TestMetricsDefaults(t *testing.T) {
	t.Parallel()

	reader, provider := newReader(t)
	tbl := newFakeTable(map[string][]string{team0: {"a"}})
	close(tbl.ready)
	s, _ := fakeStage(t, tbl, "", provider, nil)
	require.NoError(t, s.Notify(t.Context(), logs([]*logspb.LogRecord{record(stringAttr("team", team0))})))

	metrics := collect(t, reader)
	assert.NotContains(t, metrics, "tram.stage.value_map.mapped", "lookups are off by default")
	assert.NotContains(t, metrics, "tram.stage.value_map.values", "lookups are off by default")
	for _, name := range []string{"keys", "values", "staleness", "connected", "updates"} {
		assert.NotContains(t, metrics, "tram.stage.value_map.table."+name, "tables are off by default")
	}
}

func TestTableMetrics(t *testing.T) {
	t.Parallel()

	reader, provider := newReader(t)
	tbl := newFakeTable(map[string][]string{team0: {"a"}})
	close(tbl.ready)
	s, _ := fakeStage(t, tbl, "", provider, domain.ComponentMetrics{valuemap.GroupTables: true})
	require.NoError(t, s.Notify(t.Context(), logs([]*logspb.LogRecord{record(stringAttr("team", team0))})))

	metrics := collect(t, reader)
	assert.NotContains(t, metrics, "tram.stage.value_map.mapped", "lookups stay off")
	for _, name := range []string{"keys", "values", "staleness", "connected", "updates"} {
		assert.Contains(t, metrics, "tram.stage.value_map.table."+name)
	}

	updates, ok := metrics["tram.stage.value_map.table.updates"].(metricdata.Sum[int64])
	require.True(t, ok)
	byOp := map[string]int64{}
	for _, dp := range updates.DataPoints {
		op, _ := dp.Attributes.Value("op")
		byOp[op.AsString()] = dp.Value
		line, _ := dp.Attributes.Value("line")
		assert.Equal(t, "telemetry", line.AsString())
	}
	assert.Equal(t, map[string]int64{"put": 2, "delete": 0, "resync": 1}, byOp)

	require.NoError(t, s.Stop())
	assert.NotContains(t, collect(t, reader), "tram.stage.value_map.table.keys",
		"a stopped stage reports its table no more")
}

func TestMetricsTurnedAround(t *testing.T) {
	t.Parallel()

	reader, provider := newReader(t)
	tbl := newFakeTable(map[string][]string{team0: {"a", "b"}})
	close(tbl.ready)
	s, _ := fakeStage(t, tbl, "", provider, domain.ComponentMetrics{valuemap.GroupLookups: true})
	require.NoError(t, s.Notify(t.Context(), logs([]*logspb.LogRecord{
		record(stringAttr("team", team0)),
		record(stringAttr("team", team1)),
	})))

	metrics := collect(t, reader)
	assert.NotContains(t, metrics, "tram.stage.value_map.table.keys", "tables can be turned off")

	sumOf := func(name string) int64 {
		sum, ok := metrics[name].(metricdata.Sum[int64])
		require.True(t, ok, name)
		var total int64
		for _, dp := range sum.DataPoints {
			total += dp.Value
		}
		return total
	}
	assert.Equal(t, int64(1), sumOf("tram.stage.value_map.mapped"))
	assert.Equal(t, int64(1), sumOf("tram.stage.value_map.lookup_no_entry"))
	assert.Equal(t, int64(3), sumOf("tram.stage.value_map.values"), "two copies of the mapped record, one default")
}
