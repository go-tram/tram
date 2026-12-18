// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

import (
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/celentry"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

type numberKey struct {
	epoch  string
	number int64
}

// seen collects the numbered records of one event, grouped by epoch and
// number, and counts the records without numbers per signal.
type seen struct {
	arrivals    map[numberKey]*arrival
	order       []numberKey
	unsequenced map[domain.Signal]int
}

func newSeen() *seen {
	return &seen{arrivals: map[numberKey]*arrival{}, unsequenced: make(map[domain.Signal]int)}
}

// add counts a record; key returns its key, asked only for the first record
// of a number.
func (s *seen) add(signal domain.Signal, epoch string, number int64, count int, ok bool, key func() string) {
	if !ok {
		s.unsequenced[signal]++
		return
	}
	k := numberKey{epoch: epoch, number: number}
	a, found := s.arrivals[k]
	if !found {
		a = &arrival{epoch: epoch, number: number, key: key()}
		s.arrivals[k] = a
		s.order = append(s.order, k)
	}
	a.records++
	a.count = max(a.count, count)
}

func (s *seen) list() []arrival {
	out := make([]arrival, len(s.order))
	for i, k := range s.order {
		out[i] = *s.arrivals[k]
	}
	return out
}

// numbers reads the stage's attributes from attrs; ok is false without an
// epoch or a number.
func (c *Check) numbers(attrs []*commonpb.KeyValue) (string, int64, int, bool) {
	var epoch string
	var number, count int64
	var hasEpoch, hasNumber bool
	for _, kv := range attrs {
		switch kv.GetKey() {
		case c.epochAttr:
			epoch, hasEpoch = kv.GetValue().GetStringValue(), true
		case c.numberAttr:
			number, hasNumber = kv.GetValue().GetIntValue(), true
		case c.countAttr:
			count = kv.GetValue().GetIntValue()
		}
	}
	return epoch, number, int(count), hasEpoch && hasNumber && epoch != ""
}

func (c *Check) readLogs(s *seen, data *logspb.LogsData) {
	var keyOf domain.LogKey
	if c.keyLogs {
		keyOf = celentry.LogKey(c.programs.Logs, celentry.String)
	}
	for _, rl := range data.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				epoch, number, count, ok := c.numbers(r.GetAttributes())
				s.add(domain.SignalLogs, epoch, number, count, ok, func() string {
					if keyOf == nil {
						return ""
					}
					key, _ := keyOf(rl, sl, r)
					return key
				})
			}
		}
	}
}

func (c *Check) readTraces(s *seen, data *tracepb.TracesData) {
	var keyOf domain.SpanKey
	if c.keyTraces {
		keyOf = celentry.SpanKey(c.programs.Traces, celentry.String)
	}
	for _, rs := range data.GetResourceSpans() {
		for _, ss := range rs.GetScopeSpans() {
			for _, span := range ss.GetSpans() {
				epoch, number, count, ok := c.numbers(span.GetAttributes())
				s.add(domain.SignalTraces, epoch, number, count, ok, func() string {
					if keyOf == nil {
						return ""
					}
					key, _ := keyOf(rs, ss, span)
					return key
				})
			}
		}
	}
}

func (c *Check) readMetrics(s *seen, data *metricspb.MetricsData) {
	var keyOf domain.MetricKey
	if c.keyMetrics {
		keyOf = celentry.MetricKey(c.programs.Metrics, celentry.String)
	}
	for _, rm := range data.GetResourceMetrics() {
		for _, sm := range rm.GetScopeMetrics() {
			for _, m := range sm.GetMetrics() {
				for _, dp := range dataPoints(m) {
					epoch, number, count, ok := c.numbers(dp.attrs)
					s.add(domain.SignalMetrics, epoch, number, count, ok, func() string {
						if keyOf == nil {
							return ""
						}
						key, _ := keyOf(rm, sm, m, dp.msg)
						return key
					})
				}
			}
		}
	}
}

type dataPoint struct {
	msg   proto.Message
	attrs []*commonpb.KeyValue
}

// dataPoints returns the data points of m with their attributes, whatever
// its type.
func dataPoints(m *metricspb.Metric) []dataPoint {
	var out []dataPoint
	switch data := m.GetData().(type) {
	case *metricspb.Metric_Gauge:
		for _, dp := range data.Gauge.GetDataPoints() {
			out = append(out, dataPoint{dp, dp.GetAttributes()})
		}
	case *metricspb.Metric_Sum:
		for _, dp := range data.Sum.GetDataPoints() {
			out = append(out, dataPoint{dp, dp.GetAttributes()})
		}
	case *metricspb.Metric_Histogram:
		for _, dp := range data.Histogram.GetDataPoints() {
			out = append(out, dataPoint{dp, dp.GetAttributes()})
		}
	case *metricspb.Metric_ExponentialHistogram:
		for _, dp := range data.ExponentialHistogram.GetDataPoints() {
			out = append(out, dataPoint{dp, dp.GetAttributes()})
		}
	case *metricspb.Metric_Summary:
		for _, dp := range data.Summary.GetDataPoints() {
			out = append(out, dataPoint{dp, dp.GetAttributes()})
		}
	}
	return out
}
