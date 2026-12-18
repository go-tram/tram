// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/celentry"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// keySeparator joins a signal and a key into the key of a counter, so every
// signal counts on its own. Keys from CEL hold no NUL byte.
const keySeparator = "\x00"

// keyed holds the keys of one signal of an event: one per entry in the order
// the walks visit them, the distinct keys with the number of their entries,
// and, once assigned, the numbers of the distinct keys.
type keyed struct {
	signal   domain.Signal
	keys     []string
	index    map[string]int
	distinct []string
	counts   []int
	unkeyed  int
	numbers  []assignment
	// kvs holds the stage's attributes per distinct key.
	kvs [][]*commonpb.KeyValue

	// pos is the entry the next call of next returns.
	pos int
}

func newKeyed(signal domain.Signal) *keyed {
	return &keyed{signal: signal, index: map[string]int{}}
}

func (k *keyed) add(key string) {
	k.keys = append(k.keys, key)
	if key == "" {
		k.unkeyed++
		return
	}
	i, ok := k.index[key]
	if !ok {
		i = len(k.distinct)
		k.index[key] = i
		k.distinct = append(k.distinct, key)
		k.counts = append(k.counts, 0)
	}
	k.counts[i]++
}

// assign numbers the distinct keys and reports whether any entry is keyed.
func (k *keyed) assign(ctx context.Context, s *Sequence) bool {
	if k == nil {
		return false
	}
	opt := s.metrics.withSignal(k.signal)
	s.metrics.add(ctx, s.metrics.unkeyed, k.unkeyed, opt)
	if len(k.distinct) == 0 {
		return false
	}
	counterKeys := make([]string, len(k.distinct))
	for i, key := range k.distinct {
		counterKeys[i] = string(k.signal) + keySeparator + key
	}
	k.numbers = s.counters.assign(counterKeys)
	k.kvs = make([][]*commonpb.KeyValue, len(k.numbers))
	for i, a := range k.numbers {
		k.kvs[i] = s.keyValues(a, k.counts[i])
	}
	s.metrics.add(ctx, s.metrics.numbers, len(k.numbers), opt)
	return true
}

// next returns the stage's attributes for the next entry, or false for an
// unkeyed one.
func (k *keyed) next() ([]*commonpb.KeyValue, bool) {
	key := k.keys[k.pos]
	k.pos++
	if key == "" {
		return nil, false
	}
	return k.kvs[k.index[key]], true
}

func (s *Sequence) keysOfLogs(data *logspb.LogsData) (*keyed, error) {
	k := newKeyed(domain.SignalLogs)
	keyOf := celentry.LogKey(s.programs.Logs, celentry.String)
	for _, rl := range data.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				key, err := keyOf(rl, sl, r)
				if err != nil {
					return nil, err
				}
				k.add(key)
			}
		}
	}
	return k, nil
}

func (s *Sequence) keysOfTraces(data *tracepb.TracesData) (*keyed, error) {
	k := newKeyed(domain.SignalTraces)
	keyOf := celentry.SpanKey(s.programs.Traces, celentry.String)
	for _, rs := range data.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, span := range ss.GetSpans() {
				key, err := keyOf(rs, ss, span)
				if err != nil {
					return nil, err
				}
				k.add(key)
			}
		}
	}
	return k, nil
}

func (s *Sequence) keysOfMetrics(data *metricspb.MetricsData) (*keyed, error) {
	k := newKeyed(domain.SignalMetrics)
	keyOf := celentry.MetricKey(s.programs.Metrics, celentry.String)
	for _, rm := range data.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				for _, dp := range dataPoints(m) {
					key, err := keyOf(rm, sm, m, dp)
					if err != nil {
						return nil, err
					}
					k.add(key)
				}
			}
		}
	}
	return k, nil
}

// dataPoints returns the data points of m, whatever its type.
func dataPoints(m *metricspb.Metric) []proto.Message {
	var out []proto.Message
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		for _, dp := range data.Gauge.GetDataPoints() {
			out = append(out, dp)
		}
	case *metricspb.Metric_Sum:
		for _, dp := range data.Sum.GetDataPoints() {
			out = append(out, dp)
		}
	case *metricspb.Metric_Histogram:
		for _, dp := range data.Histogram.GetDataPoints() {
			out = append(out, dp)
		}
	case *metricspb.Metric_ExponentialHistogram:
		for _, dp := range data.ExponentialHistogram.GetDataPoints() {
			out = append(out, dp)
		}
	case *metricspb.Metric_Summary:
		for _, dp := range data.Summary.GetDataPoints() {
			out = append(out, dp)
		}
	}
	return out
}
