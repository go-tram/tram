// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

import (
	"iter"

	"google.golang.org/protobuf/proto"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
)

// DataPoint is a data point of any metric type.
type DataPoint interface {
	proto.Message
	GetAttributes() []*commonpb.KeyValue
}

// DataPoints yields the data points of m, whatever its type. It is for code
// that reads them; code that rebuilds a metric needs the concrete types.
func DataPoints(m *metricspb.Metric) iter.Seq[DataPoint] {
	return func(yield func(DataPoint) bool) {
		switch data := m.GetData().(type) {
		case *metricspb.Metric_Gauge:
			yieldAll(data.Gauge.GetDataPoints(), yield)
		case *metricspb.Metric_Sum:
			yieldAll(data.Sum.GetDataPoints(), yield)
		case *metricspb.Metric_Histogram:
			yieldAll(data.Histogram.GetDataPoints(), yield)
		case *metricspb.Metric_ExponentialHistogram:
			yieldAll(data.ExponentialHistogram.GetDataPoints(), yield)
		case *metricspb.Metric_Summary:
			yieldAll(data.Summary.GetDataPoints(), yield)
		}
	}
}

func yieldAll[T DataPoint](points []T, yield func(DataPoint) bool) {
	for _, dp := range points {
		if !yield(dp) {
			return
		}
	}
}
