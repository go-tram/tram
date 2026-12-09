// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package valuemap is the value map stage: it looks up an attribute of every
// record in a table and sets another attribute to the result. A source value
// maps to a list of values, and the stage passes the record on once per value.
// The table comes from the driver the spec names, e.g. static or nats_kv; the
// contract with the drivers is in package table, and only package drivers
// knows them.
package valuemap

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/stage/base"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/drivers"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
)

const Type = "value_map"

const defaultReadyTimeout = time.Minute

// Signals in the order of the lookup counts.
const (
	signalLogs = iota
	signalMetrics
	signalTraces
)

type ValueMap struct {
	*base.Stage[Spec]

	sourceAttr string
	targetAttr string
	// defaults is the list of the default value, written on a miss.
	defaults []string
	// level is the level the source attribute is read from, record or
	// resource.
	level        string
	readyTimeout time.Duration

	table     table.Table
	startOnce sync.Once
	ready     atomic.Bool
	stopOnce  sync.Once
	stopped   chan struct{}

	meter        metric.Meter
	stream       string
	tablesOn     bool
	registration metric.Registration
	lookups      lookupMetrics
	logger       *slog.Logger
}

var _ domain.Readier = (*ValueMap)(nil)

// New takes the stream the stage belongs to and the provider its metrics are
// created from, both passed on by the factory like the logger. The stream's
// metrics settings decide which of them the stage records.
func New(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	stream domain.StreamContext,
) (*ValueMap, error) {
	return newValueMap(stage, validator, logger, provider, stream, drivers.NewFactory(validator))
}

// newValueMap is [New] with the drivers to resolve the spec's `driver` from,
// so tests can inject a driver.
func newValueMap(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	stream domain.StreamContext,
	driverFactory driver.Factory[table.Driver],
) (*ValueMap, error) {
	generic, opts, drv, err := driver.Split(stage.Spec, driverFactory)
	if err != nil {
		return nil, err
	}
	b, err := base.New[Spec](stage.Name, stage.From, generic, validator)
	if err != nil {
		return nil, err
	}
	spec := b.Spec()

	readyTimeout := defaultReadyTimeout
	if spec.ReadyTimeout != "" {
		readyTimeout, err = time.ParseDuration(spec.ReadyTimeout)
		if err != nil || readyTimeout <= 0 {
			return nil, fmt.Errorf("%w: %q", ErrInvalidReadyTimeout, spec.ReadyTimeout)
		}
	}
	level := spec.Level
	if level == "" {
		level = LevelRecord
	}

	stageLogger := logger.With(slog.String("stage", stage.Name))
	t, err := drv.Open(opts, stageLogger)
	if err != nil {
		return nil, err
	}

	meter := provider.Meter(meterName)
	s := &ValueMap{
		Stage:        b,
		sourceAttr:   spec.SourceAttr,
		targetAttr:   spec.TargetAttr,
		defaults:     []string{spec.Default},
		level:        level,
		readyTimeout: readyTimeout,
		table:        t,
		stopped:      make(chan struct{}),
		meter:        meter,
		stream:       stream.Name,
		tablesOn:     stream.Metrics.TablesEnabled(),
		logger:       stageLogger,
	}
	if stream.Metrics.LookupsEnabled() {
		s.lookups = newLookupMetrics(stream.Name, stage.Name, meter)
	}
	return s, nil
}

// start starts loading the table, once. A stage only created to validate a
// stream is stopped without ever starting it.
func (s *ValueMap) start() {
	s.startOnce.Do(func() {
		select {
		case <-s.stopped:
			return
		default:
		}
		if s.tablesOn {
			s.registration = registerTableMetrics(s.stream, s.Name(), s.meter, s.table)
		}
		s.table.Start()
	})
}

// Ready starts loading the table and waits until its first copy is complete,
// at most ready_timeout. The core waits for it before the stream's source
// runs; an event that arrives earlier, e.g. after the stage was replaced while
// the source kept running, waits for it as well.
func (s *ValueMap) Ready(ctx context.Context) error {
	if s.ready.Load() {
		return nil
	}
	s.start()
	timer := time.NewTimer(s.readyTimeout)
	defer timer.Stop()
	select {
	case <-s.table.Ready():
		s.ready.Store(true)
		return nil
	case <-s.stopped:
		return ErrStopped
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("%w after %s", ErrTableNotReady, s.readyTimeout)
	}
}

// Stop stops keeping the table up to date and its metrics.
func (s *ValueMap) Stop() error {
	var err error
	s.stopOnce.Do(func() {
		close(s.stopped)
		// Waits for a start in progress, so its registration is seen.
		s.startOnce.Do(func() {})
		if s.registration != nil {
			err = s.registration.Unregister()
		}
		if closeErr := s.table.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	})
	return err
}

// Notify passes every log record, metric data point and span on once per
// value its source value maps to, each copy with one value in the target
// attribute, or once with the default value on a miss. It does not modify
// the event; it is shared with sibling branches.
func (s *ValueMap) Notify(ctx context.Context, event *domain.Event) error {
	if err := s.Ready(ctx); err != nil {
		return err
	}
	var counts lookupCounts
	mapped := *event

	if event.Logs != nil {
		mapped.Logs = s.mapLogs(&counts[signalLogs], event.Logs)
	}
	if event.Metrics != nil {
		mapped.Metrics = s.mapMetrics(&counts[signalMetrics], event.Metrics)
	}
	if event.Traces != nil {
		mapped.Traces = s.mapTraces(&counts[signalTraces], event.Traces)
	}

	if s.lookups.enabled() {
		s.lookups.record(ctx, &counts)
	}
	return s.NotifySubscribers(ctx, &mapped)
}

// fanOut returns one copy of every item per value its lookup returns, made by
// clone with the item's attributes and the target attribute set to the value.
func fanOut[T any](
	s *ValueMap,
	counts *signalCounts,
	items []T,
	resource *resourcepb.Resource,
	attrs func(T) []*commonpb.KeyValue,
	clone func(T, []*commonpb.KeyValue) T,
) []T {
	out := make([]T, 0, len(items))
	for _, item := range items {
		own := attrs(item)
		for _, value := range s.lookup(counts, own, resource) {
			out = append(out, clone(item, setAttr(own, s.targetAttr, value)))
		}
	}
	return out
}

func (s *ValueMap) mapLogs(counts *signalCounts, data *logspb.LogsData) *logspb.LogsData {
	resources := make([]*logspb.ResourceLogs, len(data.GetResourceLogs()))
	for i, rl := range data.GetResourceLogs() {
		scopes := make([]*logspb.ScopeLogs, len(rl.GetScopeLogs()))
		for j, sl := range rl.GetScopeLogs() {
			scopes[j] = &logspb.ScopeLogs{
				Scope:     sl.GetScope(),
				SchemaUrl: sl.GetSchemaUrl(),
				LogRecords: fanOut(
					s,
					counts,
					sl.GetLogRecords(),
					rl.GetResource(),
					(*logspb.LogRecord).GetAttributes,
					cloneLogRecord,
				),
			}
		}
		resources[i] = &logspb.ResourceLogs{
			Resource:  rl.GetResource(),
			SchemaUrl: rl.GetSchemaUrl(),
			ScopeLogs: scopes,
		}
	}
	return &logspb.LogsData{ResourceLogs: resources}
}

func cloneLogRecord(record *logspb.LogRecord, attrs []*commonpb.KeyValue) *logspb.LogRecord {
	return &logspb.LogRecord{
		TimeUnixNano:           record.GetTimeUnixNano(),
		ObservedTimeUnixNano:   record.GetObservedTimeUnixNano(),
		SeverityNumber:         record.GetSeverityNumber(),
		SeverityText:           record.GetSeverityText(),
		Body:                   record.GetBody(),
		Attributes:             attrs,
		DroppedAttributesCount: record.GetDroppedAttributesCount(),
		Flags:                  record.GetFlags(),
		TraceId:                record.GetTraceId(),
		SpanId:                 record.GetSpanId(),
		EventName:              record.GetEventName(),
	}
}

func (s *ValueMap) mapMetrics(counts *signalCounts, data *metricspb.MetricsData) *metricspb.MetricsData {
	resources := make([]*metricspb.ResourceMetrics, len(data.GetResourceMetrics()))
	for i, rm := range data.GetResourceMetrics() {
		scopes := make([]*metricspb.ScopeMetrics, len(rm.GetScopeMetrics()))
		for j, sm := range rm.GetScopeMetrics() {
			metrics := make([]*metricspb.Metric, len(sm.GetMetrics()))
			for k, m := range sm.GetMetrics() {
				metrics[k] = s.mapMetric(counts, m, rm.GetResource())
			}
			scopes[j] = &metricspb.ScopeMetrics{
				Scope:     sm.GetScope(),
				SchemaUrl: sm.GetSchemaUrl(),
				Metrics:   metrics,
			}
		}
		resources[i] = &metricspb.ResourceMetrics{
			Resource:     rm.GetResource(),
			SchemaUrl:    rm.GetSchemaUrl(),
			ScopeMetrics: scopes,
		}
	}
	return &metricspb.MetricsData{ResourceMetrics: resources}
}

// mapMetric copies the data points of m; a metric's metadata is shared by all
// copies of its data points.
func (s *ValueMap) mapMetric(
	counts *signalCounts,
	m *metricspb.Metric,
	resource *resourcepb.Resource,
) *metricspb.Metric {
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		out := withoutData(m)
		out.Data = &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
			DataPoints: fanOut(s, counts, data.Gauge.GetDataPoints(), resource,
				(*metricspb.NumberDataPoint).GetAttributes, cloneNumberDataPoint),
		}}
		return out
	case *metricspb.Metric_Sum:
		out := withoutData(m)
		out.Data = &metricspb.Metric_Sum{Sum: &metricspb.Sum{
			DataPoints: fanOut(s, counts, data.Sum.GetDataPoints(), resource,
				(*metricspb.NumberDataPoint).GetAttributes, cloneNumberDataPoint),
			AggregationTemporality: data.Sum.GetAggregationTemporality(),
			IsMonotonic:            data.Sum.GetIsMonotonic(),
		}}
		return out
	case *metricspb.Metric_Histogram:
		out := withoutData(m)
		out.Data = &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
			DataPoints: fanOut(s, counts, data.Histogram.GetDataPoints(), resource,
				(*metricspb.HistogramDataPoint).GetAttributes, cloneHistogramDataPoint),
			AggregationTemporality: data.Histogram.GetAggregationTemporality(),
		}}
		return out
	case *metricspb.Metric_ExponentialHistogram:
		out := withoutData(m)
		out.Data = &metricspb.Metric_ExponentialHistogram{ExponentialHistogram: &metricspb.ExponentialHistogram{
			DataPoints: fanOut(s, counts, data.ExponentialHistogram.GetDataPoints(), resource,
				(*metricspb.ExponentialHistogramDataPoint).GetAttributes, cloneExponentialHistogramDataPoint),
			AggregationTemporality: data.ExponentialHistogram.GetAggregationTemporality(),
		}}
		return out
	case *metricspb.Metric_Summary:
		out := withoutData(m)
		out.Data = &metricspb.Metric_Summary{Summary: &metricspb.Summary{
			DataPoints: fanOut(s, counts, data.Summary.GetDataPoints(), resource,
				(*metricspb.SummaryDataPoint).GetAttributes, cloneSummaryDataPoint),
		}}
		return out
	}
	return m
}

// withoutData returns a copy of m without its data points, keeping its name,
// description, unit and metadata.
func withoutData(m *metricspb.Metric) *metricspb.Metric {
	return &metricspb.Metric{
		Name:        m.GetName(),
		Description: m.GetDescription(),
		Unit:        m.GetUnit(),
		Metadata:    m.GetMetadata(),
	}
}

func cloneNumberDataPoint(dp *metricspb.NumberDataPoint, attrs []*commonpb.KeyValue) *metricspb.NumberDataPoint {
	return &metricspb.NumberDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Value:             dp.GetValue(),
		Exemplars:         dp.GetExemplars(),
		Flags:             dp.GetFlags(),
	}
}

func cloneHistogramDataPoint(
	dp *metricspb.HistogramDataPoint,
	attrs []*commonpb.KeyValue,
) *metricspb.HistogramDataPoint {
	return &metricspb.HistogramDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.Sum,
		BucketCounts:      dp.GetBucketCounts(),
		ExplicitBounds:    dp.GetExplicitBounds(),
		Exemplars:         dp.GetExemplars(),
		Flags:             dp.GetFlags(),
		Min:               dp.Min,
		Max:               dp.Max,
	}
}

func cloneExponentialHistogramDataPoint(
	dp *metricspb.ExponentialHistogramDataPoint,
	attrs []*commonpb.KeyValue,
) *metricspb.ExponentialHistogramDataPoint {
	return &metricspb.ExponentialHistogramDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.Sum,
		Scale:             dp.GetScale(),
		ZeroCount:         dp.GetZeroCount(),
		Positive:          dp.GetPositive(),
		Negative:          dp.GetNegative(),
		Flags:             dp.GetFlags(),
		Exemplars:         dp.GetExemplars(),
		Min:               dp.Min,
		Max:               dp.Max,
		ZeroThreshold:     dp.GetZeroThreshold(),
	}
}

func cloneSummaryDataPoint(dp *metricspb.SummaryDataPoint, attrs []*commonpb.KeyValue) *metricspb.SummaryDataPoint {
	return &metricspb.SummaryDataPoint{
		Attributes:        attrs,
		StartTimeUnixNano: dp.GetStartTimeUnixNano(),
		TimeUnixNano:      dp.GetTimeUnixNano(),
		Count:             dp.GetCount(),
		Sum:               dp.GetSum(),
		QuantileValues:    dp.GetQuantileValues(),
		Flags:             dp.GetFlags(),
	}
}

func (s *ValueMap) mapTraces(counts *signalCounts, data *tracepb.TracesData) *tracepb.TracesData {
	resources := make([]*tracepb.ResourceSpans, len(data.GetResourceSpans()))
	for i, rs := range data.GetResourceSpans() {
		scopes := make([]*tracepb.ScopeSpans, len(rs.GetScopeSpans()))
		for j, ss := range rs.GetScopeSpans() {
			scopes[j] = &tracepb.ScopeSpans{
				Scope:     ss.GetScope(),
				SchemaUrl: ss.GetSchemaUrl(),
				Spans:     fanOut(s, counts, ss.GetSpans(), rs.GetResource(), (*tracepb.Span).GetAttributes, cloneSpan),
			}
		}
		resources[i] = &tracepb.ResourceSpans{
			Resource:   rs.GetResource(),
			SchemaUrl:  rs.GetSchemaUrl(),
			ScopeSpans: scopes,
		}
	}
	return &tracepb.TracesData{ResourceSpans: resources}
}

func cloneSpan(span *tracepb.Span, attrs []*commonpb.KeyValue) *tracepb.Span {
	return &tracepb.Span{
		TraceId:                span.GetTraceId(),
		SpanId:                 span.GetSpanId(),
		TraceState:             span.GetTraceState(),
		ParentSpanId:           span.GetParentSpanId(),
		Flags:                  span.GetFlags(),
		Name:                   span.GetName(),
		Kind:                   span.GetKind(),
		StartTimeUnixNano:      span.GetStartTimeUnixNano(),
		EndTimeUnixNano:        span.GetEndTimeUnixNano(),
		Attributes:             attrs,
		DroppedAttributesCount: span.GetDroppedAttributesCount(),
		Events:                 span.GetEvents(),
		DroppedEventsCount:     span.GetDroppedEventsCount(),
		Links:                  span.GetLinks(),
		DroppedLinksCount:      span.GetDroppedLinksCount(),
		Status:                 span.GetStatus(),
	}
}

// lookup looks up the source attribute, counts the outcome and returns the
// values to write: the values the table maps the source value to, or the
// default on a miss. The level decides where the source attribute is read
// from: from the resource with level resource, from attrs, the record's own
// attributes, with level record. A source value that is not a string cannot
// have a table entry.
func (s *ValueMap) lookup(
	counts *signalCounts,
	attrs []*commonpb.KeyValue,
	resource *resourcepb.Resource,
) []string {
	source := attrs
	if s.level == LevelResource {
		source = resource.GetAttributes()
	}
	for _, attr := range source {
		if attr.GetKey() != s.sourceAttr {
			continue
		}
		value, isString := attr.GetValue().GetValue().(*commonpb.AnyValue_StringValue)
		if !isString {
			counts.add(outcomeNoEntry, 1)
			return s.defaults
		}
		values, inTable := s.table.Lookup(value.StringValue)
		if !inTable {
			counts.add(outcomeNoEntry, 1)
			return s.defaults
		}
		counts.add(outcomeMapped, len(values))
		return values
	}
	counts.add(outcomeMissingAttr, 1)
	return s.defaults
}

// setAttr returns a copy of attrs with the attribute key set to a string
// value, replacing an existing attribute or appending a new one. The
// attributes of the input are not modified.
func setAttr(attrs []*commonpb.KeyValue, key, value string) []*commonpb.KeyValue {
	out := make([]*commonpb.KeyValue, len(attrs), len(attrs)+1)
	copy(out, attrs)
	for i, attr := range out {
		if attr.GetKey() == key {
			out[i] = stringAttr(key, value)
			return out
		}
	}
	return append(out, stringAttr(key, value))
}

func stringAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}
