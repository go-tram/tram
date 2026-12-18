// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package transform

import (
	"slices"

	"github.com/go-tram/tram/internal/adapters/otlpcopy"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// The copies are shallow, see package otlpcopy: they share every field with
// the original but get a slice of attributes of their own, a clone of the
// original's. The operations on attributes replace key-value pairs instead
// of changing them, so the original, which sibling branches share, stays as
// it is.

func copyResource(r *resourcepb.Resource) *resourcepb.Resource {
	return otlpcopy.Resource(r, slices.Clone(r.GetAttributes()))
}

func copyScope(s *commonpb.InstrumentationScope) *commonpb.InstrumentationScope {
	return otlpcopy.Scope(s, slices.Clone(s.GetAttributes()))
}

func copyLogRecord(r *logspb.LogRecord) *logspb.LogRecord {
	return otlpcopy.LogRecord(r, slices.Clone(r.GetAttributes()))
}

func copySpan(s *tracepb.Span) *tracepb.Span {
	return otlpcopy.Span(s, slices.Clone(s.GetAttributes()))
}

// copyMetric copies m without its data, which the caller sets.
func copyMetric(m *metricspb.Metric) *metricspb.Metric {
	return otlpcopy.MetricWithoutData(m)
}

func copyNumberDataPoint(dp *metricspb.NumberDataPoint) *metricspb.NumberDataPoint {
	return otlpcopy.NumberDataPoint(dp, slices.Clone(dp.GetAttributes()))
}

func copyHistogramDataPoint(dp *metricspb.HistogramDataPoint) *metricspb.HistogramDataPoint {
	return otlpcopy.HistogramDataPoint(dp, slices.Clone(dp.GetAttributes()))
}

func copyExponentialHistogramDataPoint(
	dp *metricspb.ExponentialHistogramDataPoint,
) *metricspb.ExponentialHistogramDataPoint {
	return otlpcopy.ExponentialHistogramDataPoint(dp, slices.Clone(dp.GetAttributes()))
}

func copySummaryDataPoint(dp *metricspb.SummaryDataPoint) *metricspb.SummaryDataPoint {
	return otlpcopy.SummaryDataPoint(dp, slices.Clone(dp.GetAttributes()))
}
