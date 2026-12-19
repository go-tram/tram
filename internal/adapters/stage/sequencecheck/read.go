// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

import (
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
	return &seen{
		arrivals: map[numberKey]*arrival{}, unsequenced: make(map[domain.Signal]int),
	}
}

// add counts a record; key returns its key, asked only for the first record
// of a number.
func (s *seen) add(signal domain.Signal, n numbered, ok bool, key func() string) {
	if !ok {
		s.unsequenced[signal]++
		return
	}
	k := numberKey{epoch: n.epoch, number: n.number}
	a, found := s.arrivals[k]
	if !found {
		a = &arrival{epoch: n.epoch, number: n.number, key: key()}
		s.arrivals[k] = a
		s.order = append(s.order, k)
	}
	a.records++
	a.count = max(a.count, n.count)
	a.burned = a.burned || n.burned
	a.closed = a.closed || n.closed
}

func (s *seen) list() []arrival {
	out := make([]arrival, len(s.order))
	for i, k := range s.order {
		out[i] = *s.arrivals[k]
	}
	return out
}

// numbered is what the sequence stage wrote on a record.
type numbered struct {
	epoch     string
	number    int64
	hasNumber bool
	count     int
	// burned marks a burn marker.
	burned bool
	// closed marks a close marker.
	closed bool
}

// numbers reads the stage's attributes from attrs; ok is false without an
// epoch or a number.
func (c *Check) numbers(attrs []*commonpb.KeyValue) (numbered, bool) {
	var n numbered
	var hasEpoch bool
	for _, kv := range attrs {
		switch kv.GetKey() {
		case c.epochAttr:
			n.epoch, hasEpoch = kv.GetValue().GetStringValue(), true
		case c.numberAttr:
			n.number, n.hasNumber = kv.GetValue().GetIntValue(), true
		case c.countAttr:
			n.count = int(kv.GetValue().GetIntValue())
		case c.burnedAttr:
			n.burned = kv.GetValue().GetBoolValue()
		case c.closedAttr:
			n.closed = kv.GetValue().GetBoolValue()
		}
	}
	return n, hasEpoch && n.epoch != "" && n.hasNumber
}

func (c *Check) readLogs(s *seen, data *logspb.LogsData) {
	var keyOf domain.LogKey
	if c.keyLogs {
		keyOf = celentry.LogKey(c.programs.Logs, celentry.String)
	}
	for _, rl := range data.GetResourceLogs() {
		for _, sl := range rl.GetScopeLogs() {
			for _, r := range sl.GetLogRecords() {
				n, ok := c.numbers(r.GetAttributes())
				s.add(domain.SignalLogs, n, ok, func() string {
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
				n, ok := c.numbers(span.GetAttributes())
				s.add(domain.SignalTraces, n, ok, func() string {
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
				for dp := range domain.DataPoints(m) {
					n, ok := c.numbers(dp.GetAttributes())
					s.add(domain.SignalMetrics, n, ok, func() string {
						if keyOf == nil {
							return ""
						}
						key, _ := keyOf(rm, sm, m, dp)
						return key
					})
				}
			}
		}
	}
}
