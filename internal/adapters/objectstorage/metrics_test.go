// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package objectstorage_test

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/go-tram/tram/internal/adapters/objectstorage"
)

type metricsTestStore struct{}

func (metricsTestStore) Location() string                                { return "memory://" }
func (metricsTestStore) CheckKey(string) error                           { return nil }
func (metricsTestStore) Close() error                                    { return nil }
func (metricsTestStore) Put(context.Context, objectstorage.Object) error { return nil }
func (metricsTestStore) Get(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("data")), nil
}

func TestStoreMetrics(t *testing.T) {
	t.Parallel()

	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	store := objectstorage.WithReaderMetrics(
		metricsTestStore{}, provider, "telemetry", "archive", objectstorage.SinkNames(),
	)
	require.NoError(t, store.Put(t.Context(), objectstorage.Object{Key: "a", Body: []byte("abc")}))
	body, err := store.Get(t.Context(), "a")
	require.NoError(t, err)
	data, err := io.ReadAll(body)
	require.NoError(t, err)
	require.Equal(t, "data", string(data))
	require.NoError(t, body.Close())

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	metrics := map[string]metricdata.Aggregation{}
	for _, scope := range collected.ScopeMetrics {
		for _, item := range scope.Metrics {
			metrics[item.Name] = item.Data
		}
	}

	puts, ok := metrics["tram.sink.object_storage.puts"].(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, puts.DataPoints, 1)
	require.Equal(t, int64(1), puts.DataPoints[0].Value)
	requireMetricLabels(t, puts.DataPoints[0].Attributes, "archive", "object_storage", "success")

	gets, ok := metrics["tram.sink.object_storage.gets"].(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, gets.DataPoints, 1)
	require.Equal(t, int64(1), gets.DataPoints[0].Value)
	requireMetricLabels(t, gets.DataPoints[0].Attributes, "archive", "object_storage", "success")

	putDuration, ok := metrics["tram.sink.object_storage.put.duration"].(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, putDuration.DataPoints, 1)
	require.Equal(t, uint64(1), putDuration.DataPoints[0].Count)
	require.Equal(t, []float64{
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60,
	}, putDuration.DataPoints[0].Bounds)
	getDuration, ok := metrics["tram.sink.object_storage.get.duration"].(metricdata.Histogram[float64])
	require.True(t, ok)
	require.Len(t, getDuration.DataPoints, 1)
	require.Equal(t, uint64(1), getDuration.DataPoints[0].Count)
	require.Equal(t, []float64{
		0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1,
		0.25, 0.5, 1, 2.5, 5, 10, 15, 30, 60,
	}, getDuration.DataPoints[0].Bounds)

	putBytes, ok := metrics["tram.sink.object_storage.put.bytes"].(metricdata.Histogram[int64])
	require.True(t, ok)
	require.Len(t, putBytes.DataPoints, 1)
	require.Equal(t, int64(3), putBytes.DataPoints[0].Sum)
	getBytes, ok := metrics["tram.sink.object_storage.get.bytes"].(metricdata.Histogram[int64])
	require.True(t, ok)
	require.Len(t, getBytes.DataPoints, 1)
	require.Equal(t, int64(4), getBytes.DataPoints[0].Sum)
	requireMetricLabels(t, getBytes.DataPoints[0].Attributes, "archive", "object_storage", "")

	claimStore := objectstorage.WithReaderMetrics(
		metricsTestStore{}, provider, "telemetry", "broker", objectstorage.ClaimCheckNames(),
	)
	claimBody, err := claimStore.Get(t.Context(), "claim")
	require.NoError(t, err)
	require.NoError(t, claimBody.Close())
	require.NoError(t, reader.Collect(t.Context(), &collected))
	metrics = map[string]metricdata.Aggregation{}
	for _, scope := range collected.ScopeMetrics {
		for _, item := range scope.Metrics {
			metrics[item.Name] = item.Data
		}
	}
	claimGets, ok := metrics["tram.source.broker.claim_check.gets"].(metricdata.Sum[int64])
	require.True(t, ok)
	require.Len(t, claimGets.DataPoints, 1)
	requireMetricLabels(t, claimGets.DataPoints[0].Attributes, "broker", "claim_check", "success")
}

func TestMeasuredReaderRecordsBytesOnEarlyClose(t *testing.T) {
	t.Parallel()

	reader := metric.NewManualReader()
	provider := metric.NewMeterProvider(metric.WithReader(reader))
	t.Cleanup(func() { require.NoError(t, provider.Shutdown(context.Background())) })

	store := objectstorage.WithReaderMetrics(
		metricsTestStore{}, provider, "telemetry", "archive", objectstorage.SinkNames(),
	)
	body, err := store.Get(t.Context(), "a")
	require.NoError(t, err)
	buf := make([]byte, 2)
	n, err := body.Read(buf)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.NoError(t, body.Close())

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	for _, scope := range collected.ScopeMetrics {
		for _, item := range scope.Metrics {
			if item.Name != "tram.sink.object_storage.get.bytes" {
				continue
			}
			histogram, ok := item.Data.(metricdata.Histogram[int64])
			require.True(t, ok)
			require.Len(t, histogram.DataPoints, 1)
			require.Equal(t, uint64(1), histogram.DataPoints[0].Count)
			require.Equal(t, int64(2), histogram.DataPoints[0].Sum)
			return
		}
	}
	require.Fail(t, "get byte histogram was not recorded")
}

func requireMetricLabels(t *testing.T, attrs attribute.Set, node, use, outcome string) {
	t.Helper()
	line, lineFound := attrs.Value("line")
	require.True(t, lineFound, "line")
	require.Equal(t, "telemetry", line.AsString(), "line")
	for key, want := range map[string]string{
		"node": node, "use": use,
	} {
		got, labelFound := attrs.Value(attribute.Key(key))
		require.True(t, labelFound, key)
		require.Equal(t, want, got.AsString(), key)
	}
	if outcome != "" {
		got, outcomeFound := attrs.Value("outcome")
		require.True(t, outcomeFound, "outcome")
		require.Equal(t, outcome, got.AsString(), "outcome")
	}
}
