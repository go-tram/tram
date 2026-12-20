// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package objectstorage

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

const (
	metricsMeterName = "github.com/go-tram/tram/internal/adapters/objectstorage"
	metricKindSink   = "sink"
	metricKindSource = "source"
)

func durationBucketBoundaries() []float64 {
	return []float64{
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60,
	}
}

// MetricNames explicitly names the component dimensions of object storage
// metrics. Use is the bounded label value that identifies why the store is used.
type MetricNames struct {
	PutKind   string
	GetKind   string
	Component string
	Use       string
}

// SinkNames names metrics for the object storage sink.
func SinkNames() MetricNames {
	return MetricNames{
		PutKind: metricKindSink, GetKind: metricKindSink,
		Component: "object_storage", Use: "object_storage",
	}
}

// ClaimCheckNames names metrics for claim check operations of broker
// sinks and sources.
func ClaimCheckNames() MetricNames {
	return MetricNames{
		PutKind: metricKindSink, GetKind: metricKindSource,
		Component: "broker.claim_check", Use: "claim_check",
	}
}

// The groups of the object storage metrics of a component.
const (
	// GroupOperations are the puts and gets by outcome.
	GroupOperations = "operations"
	// GroupDurations are the times puts and gets took.
	GroupDurations = "durations"
	// GroupSizes are the bytes put and read.
	GroupSizes = "sizes"
)

// MetricGroups are the groups of the object storage metrics of a component
// that keeps objects or claim checks in object storage, all off by default:
// the histograms add a series per bucket.
func MetricGroups() domain.MetricGroups {
	return domain.MetricGroups{GroupOperations: false, GroupDurations: false, GroupSizes: false}
}

// NewGroups returns the meters of the object storage metrics of a component,
// as set by set.
func NewGroups(provider metric.MeterProvider, set domain.ComponentMetrics) metrics.Groups {
	return metrics.NewGroups(provider, metricsMeterName, MetricGroups(), set)
}

// WithMetrics wraps store with the metrics of groups that are on, labelled
// with the line and the node. The use label distinguishes direct object
// storage from a claim check. With every group off, store is returned as is.
func WithMetrics(store Store, groups metrics.Groups, line domain.LineContext, node string, names MetricNames) Store {
	m, ok := newMetricsStore(store, groups, line, node, names)
	if !ok {
		return store
	}
	return m
}

// WithReaderMetrics wraps a readable store and preserves its Reader interface.
func WithReaderMetrics(
	store Reader, groups metrics.Groups, line domain.LineContext, node string, names MetricNames,
) Reader {
	m, ok := newMetricsStore(store, groups, line, node, names)
	if !ok {
		return store
	}
	return &metricsReaderStore{metricsStore: m, reader: store}
}

func newMetricsStore(
	store Store,
	groups metrics.Groups,
	line domain.LineContext,
	node string,
	names MetricNames,
) (*metricsStore, bool) {
	if store == nil {
		return nil, false
	}
	if !groups.Enabled(GroupOperations) && !groups.Enabled(GroupDurations) && !groups.Enabled(GroupSizes) {
		return nil, false
	}
	meter := groups.Meter(GroupOperations)
	puts, errPut := meter.Int64Counter(metrics.Name(names.PutKind, names.Component, "puts"),
		metric.WithUnit("{operation}"), metric.WithDescription("Object storage put operations"))

	gets, errGet := meter.Int64Counter(metrics.Name(names.GetKind, names.Component, "gets"),
		metric.WithUnit("{operation}"), metric.WithDescription("Object storage get operations"))

	meter = groups.Meter(GroupDurations)
	putDuration, errPutDuration := meter.Float64Histogram(
		metrics.Name(names.PutKind, names.Component, "put", "duration"),
		metric.WithUnit("s"),
		metric.WithDescription("Time spent putting an object"),
		metric.WithExplicitBucketBoundaries(durationBucketBoundaries()...),
	)
	getDuration, errGetDuration := meter.Float64Histogram(
		metrics.Name(names.GetKind, names.Component, "get", "duration"),
		metric.WithUnit("s"),
		metric.WithDescription("Time spent retrieving an object"),
		metric.WithExplicitBucketBoundaries(durationBucketBoundaries()...),
	)
	meter = groups.Meter(GroupSizes)
	putBytes, errPutBytes := meter.Int64Histogram(metrics.Name(names.PutKind, names.Component, "put", "bytes"),
		metric.WithUnit("By"), metric.WithDescription("Bytes submitted when putting an object"))

	getBytes, errGetBytes := meter.Int64Histogram(metrics.Name(names.GetKind, names.Component, "get", "bytes"),
		metric.WithUnit("By"), metric.WithDescription("Bytes read while retrieving an object"))

	if errors.Join(errPut, errGet, errPutDuration, errGetDuration, errPutBytes, errGetBytes) != nil {
		return nil, false
	}
	return &metricsStore{
		Store:       store,
		puts:        puts,
		gets:        gets,
		putDuration: putDuration,
		getDuration: getDuration,
		putBytes:    putBytes,
		getBytes:    getBytes,
		attributes:  attribute.NewSet(metrics.NodeLabels(line, node, attribute.String(metrics.LabelUse, names.Use))...),
	}, true
}

type metricsStore struct {
	Store

	puts, gets               metric.Int64Counter
	putDuration, getDuration metric.Float64Histogram
	putBytes, getBytes       metric.Int64Histogram
	attributes               attribute.Set
}

func (s *metricsStore) Put(ctx context.Context, object Object) error {
	start := time.Now()
	err := s.Store.Put(ctx, object)
	attrs := s.withOutcome(outcome(err))
	s.puts.Add(ctx, 1, metric.WithAttributeSet(attrs))
	s.putDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributeSet(attrs))
	s.putBytes.Record(ctx, int64(len(object.Body)), metric.WithAttributeSet(attrs))
	return err
}

type metricsReaderStore struct {
	*metricsStore

	reader Reader
}

func (s *metricsReaderStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	start := time.Now()
	body, err := s.reader.Get(ctx, key)
	attrs := s.withOutcome(outcome(err))
	s.gets.Add(ctx, 1, metric.WithAttributeSet(attrs))
	s.getDuration.Record(ctx, time.Since(start).Seconds(), metric.WithAttributeSet(attrs))
	if err != nil {
		return nil, err
	}
	return &measuredReader{ReadCloser: body, ctx: ctx, histogram: s.getBytes, attrs: s.attributes}, nil
}

func (s *metricsStore) withOutcome(value string) attribute.Set {
	return attribute.NewSet(append(s.attributes.ToSlice(), attribute.String(metrics.LabelOutcome, value))...)
}

func outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrRejected):
		return "rejected"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "cancelled"
	default:
		return "error"
	}
}

type measuredReader struct {
	io.ReadCloser

	ctx       context.Context
	histogram metric.Int64Histogram
	attrs     attribute.Set
	bytes     int64
	once      sync.Once
}

func (r *measuredReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.bytes += int64(n)
	if err != nil {
		r.record()
	}
	return n, err
}

func (r *measuredReader) Close() error {
	err := r.ReadCloser.Close()
	r.record()
	return err
}

func (r *measuredReader) record() {
	r.once.Do(func() {
		r.histogram.Record(r.ctx, r.bytes, metric.WithAttributeSet(r.attrs))
	})
}
