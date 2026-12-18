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

// WithMetrics wraps store with operation metrics carrying its line and node
// identity. The use label distinguishes direct object storage from claim check.
func WithMetrics(store Store, provider metric.MeterProvider, line, node string, names MetricNames) Store {
	// The returned store retains ownership: on setup failure it is returned unchanged, and on success it is retained by the metrics wrapper.
	//noinspection GoResourceLeak
	m, ok := newMetricsStore(store, provider, line, node, names)
	if !ok {
		return store
	}
	return m
}

// WithReaderMetrics wraps a readable store and preserves its Reader interface.
func WithReaderMetrics(store Reader, provider metric.MeterProvider, line, node string, names MetricNames) Reader {
	// The returned store retains ownership: on setup failure it is returned unchanged, and on success it is retained by the metrics wrapper.
	//noinspection GoResourceLeak
	m, ok := newMetricsStore(store, provider, line, node, names)
	if !ok {
		return store
	}
	return &metricsReaderStore{metricsStore: m, reader: store}
}

func newMetricsStore(
	store Store,
	provider metric.MeterProvider,
	line, node string,
	names MetricNames,
) (*metricsStore, bool) {
	if store == nil || provider == nil {
		return nil, false
	}
	meter := provider.Meter(metricsMeterName)
	puts, errPut := meter.Int64Counter(metrics.Name(names.PutKind, names.Component, "puts"),
		metric.WithUnit("{operation}"), metric.WithDescription("Object storage put operations"))

	gets, errGet := meter.Int64Counter(metrics.Name(names.GetKind, names.Component, "gets"),
		metric.WithUnit("{operation}"), metric.WithDescription("Object storage get operations"))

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
	putBytes, errPutBytes := meter.Int64Histogram(metrics.Name(names.PutKind, names.Component, "put", "bytes"),
		metric.WithUnit("By"), metric.WithDescription("Bytes submitted when putting an object"))

	getBytes, errGetBytes := meter.Int64Histogram(metrics.Name(names.GetKind, names.Component, "get", "bytes"),
		metric.WithUnit("By"), metric.WithDescription("Bytes read while retrieving an object"))

	if errors.Join(errPut, errGet, errPutDuration, errGetDuration, errPutBytes, errGetBytes) != nil {
		return nil, false
	}
	labels := []attribute.KeyValue{
		attribute.String(metrics.LabelLine, line),
		attribute.String(metrics.LabelNode, node),
		attribute.String(metrics.LabelUse, names.Use),
	}
	return &metricsStore{
		Store:       store,
		puts:        puts,
		gets:        gets,
		putDuration: putDuration,
		getDuration: getDuration,
		putBytes:    putBytes,
		getBytes:    getBytes,
		attributes:  attribute.NewSet(labels...),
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
		return "success"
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
