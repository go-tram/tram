// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

import (
	"errors"
	"fmt"

	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/proto"
)

// The values of the `oversize` field of sinks with a size limit.
const (
	// OversizeReject rejects an event whose payload is larger than the limit.
	OversizeReject = "reject"
	// OversizeSplit splits it into payloads that fit.
	OversizeSplit = "split"
)

// halves is the number of parts HalveEvent splits into, and the fewest
// entries it needs.
const halves = 2

// ErrEntryTooLarge is the reason a payload cannot be split to fit: a single
// log record, span or data point is larger than the limit on its own.
var ErrEntryTooLarge = errors.New("a single entry is larger than the limit")

// HalveEvent splits an event of one signal into two: the first and the second
// half of its entries, log records, spans or data points, in their order, in
// copies of their resource and scope containers. It returns false for an
// event with fewer than two entries.
func HalveEvent(e *Event) (*Event, *Event, bool) {
	switch {
	case e.Logs != nil:
		first, second, ok := halve(logsShape(), e.Logs)
		return &Event{Logs: first}, &Event{Logs: second}, ok
	case e.Traces != nil:
		first, second, ok := halve(tracesShape(), e.Traces)
		return &Event{Traces: first}, &Event{Traces: second}, ok
	case e.Metrics != nil:
		first, second, ok := halveMetrics(e.Metrics)
		return &Event{Metrics: first}, &Event{Metrics: second}, ok
	default:
		return nil, nil, false
	}
}

func halve[D any, R, S, E comparable](sh shape[D, R, S, E], data D) (D, D, bool) {
	n := 0
	for _, r := range sh.resources(data) {
		for _, s := range sh.scopes(r) {
			n += len(sh.entries(s))
		}
	}
	var zero D
	if n < halves {
		return zero, zero, false
	}
	i := 0
	parts, err := partition(sh, data, func(R, S, E) (string, error) {
		i++
		return half(i-1, n), nil
	})
	if err != nil || len(parts) != halves {
		return zero, zero, false
	}
	return parts[0].Data, parts[1].Data, true
}

// halveMetrics halves along data points, so a single large metric splits
// too. A metric without data points counts as one entry.
func halveMetrics(data *metricspb.MetricsData) (*metricspb.MetricsData, *metricspb.MetricsData, bool) {
	n := 0
	count := func(*metricspb.ResourceMetrics, *metricspb.ScopeMetrics, *metricspb.Metric, proto.Message) (string, error) {
		n++
		return "", nil
	}
	if _, err := PartitionMetrics(data, count); err != nil || n < halves {
		return nil, nil, false
	}
	i := 0
	parts, err := PartitionMetrics(data,
		func(*metricspb.ResourceMetrics, *metricspb.ScopeMetrics, *metricspb.Metric, proto.Message) (string, error) {
			i++
			return half(i-1, n), nil
		})
	if err != nil || len(parts) != halves {
		return nil, nil, false
	}
	return parts[0].Data, parts[1].Data, true
}

// half is the key of entry i of n: the first half before the second.
func half(i, n int) string {
	if i < n/2 {
		return "a"
	}
	return "b"
}

// EncodeToFit encodes an event of one signal with encode. If the result is
// larger than limit bytes, it halves the event and encodes the halves, again
// and again, until every part fits, and returns the encoded parts in the
// order of their entries. It measures what encode returns, so the limit holds
// for the payload as the sink sends it. A single entry larger than limit
// fails with ErrEntryTooLarge.
func EncodeToFit(e *Event, limit int, encode func(*Event) ([]byte, error)) ([][]byte, error) {
	body, err := encode(e)
	if err != nil {
		return nil, err
	}
	if len(body) <= limit {
		return [][]byte{body}, nil
	}
	first, second, ok := HalveEvent(e)
	if !ok {
		return nil, fmt.Errorf("%w: %d bytes, limit %d", ErrEntryTooLarge, len(body), limit)
	}
	bodies, err := EncodeToFit(first, limit, encode)
	if err != nil {
		return nil, err
	}
	rest, err := EncodeToFit(second, limit, encode)
	if err != nil {
		return nil, err
	}
	return append(bodies, rest...), nil
}
