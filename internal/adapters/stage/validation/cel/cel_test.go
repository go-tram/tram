// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package cel_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/celenv"
	"github.com/go-tram/tram/internal/adapters/stage/validation"
	"github.com/go-tram/tram/internal/adapters/stage/validation/cel"
	"github.com/go-tram/tram/internal/core/domain"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracespb "go.opentelemetry.io/proto/otlp/trace/v1"
)

const (
	metricsServiceIsTest = "metrics.resource_metrics.all(resMetric, resMetric.resource.attributes.exists(attr, attr.key == 'service.name' && attr.value.string_value == 'test'))"
	tracesServiceIsTest  = "traces.resource_spans.all(resSpan, resSpan.resource.attributes.exists(attr, attr.key == 'service.name' && attr.value.string_value == 'test'))"
	serviceNameKey       = "service.name"
)

func TestCELValidator(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name        string
		spec        domain.StageSpec
		event       domain.Event
		initErr     error
		validateErr error
	}{
		{
			name: "invalid logs cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"logs":        "invalid",
					"on_mismatch": "drop",
				},
			},
			initErr: cel.ErrInvalidLogsExpression,
		},
		{
			name: "valid logs without cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Logs: &logspb.LogsData{
					ResourceLogs: []*logspb.ResourceLogs{
						{
							ScopeLogs: []*logspb.ScopeLogs{
								{
									LogRecords: []*logspb.LogRecord{
										{
											Attributes: []*commonpb.KeyValue{
												{
													Key: serviceNameKey,
													Value: &commonpb.AnyValue{
														Value: &commonpb.AnyValue_StringValue{StringValue: "test"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name: "valid logs with cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"logs":        "logs.resource_logs.all(resLog, resLog.scope_logs.all(scopeLog, scopeLog.log_records.exists(record, record.attributes.exists(attr, attr.key == 'service.name' && attr.value.string_value == 'test'))))",
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Logs: &logspb.LogsData{
					ResourceLogs: []*logspb.ResourceLogs{
						{
							ScopeLogs: []*logspb.ScopeLogs{
								{
									LogRecords: []*logspb.LogRecord{
										{
											Attributes: []*commonpb.KeyValue{
												{
													Key: serviceNameKey,
													Value: &commonpb.AnyValue{
														Value: &commonpb.AnyValue_StringValue{StringValue: "test"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name: "drop logs",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"logs":        "logs.resource_logs.all(resLog, resLog.scope_logs.all(scopeLog, scopeLog.log_records.exists(record, record.attributes.exists(attr, attr.key == 'service.name' && attr.value.string_value == 'test2'))))",
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Logs: &logspb.LogsData{
					ResourceLogs: []*logspb.ResourceLogs{
						{
							ScopeLogs: []*logspb.ScopeLogs{
								{
									LogRecords: []*logspb.LogRecord{
										{
											Attributes: []*commonpb.KeyValue{
												{
													Key: serviceNameKey,
													Value: &commonpb.AnyValue{
														Value: &commonpb.AnyValue_StringValue{StringValue: "test"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
		},
		{
			name: "reject logs",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"logs":        "logs.resource_logs.all(resLog, resLog.scope_logs.all(scopeLog, scopeLog.log_records.exists(record, record.attributes.exists(attr, attr.key == 'service.name' && attr.value.string_value == 'test'))))",
					"on_mismatch": "reject",
				},
			},
			event: domain.Event{
				Logs: &logspb.LogsData{
					ResourceLogs: []*logspb.ResourceLogs{
						{
							ScopeLogs: []*logspb.ScopeLogs{
								{
									LogRecords: []*logspb.LogRecord{
										{
											Attributes: []*commonpb.KeyValue{
												{
													Key: serviceNameKey,
													Value: &commonpb.AnyValue{
														Value: &commonpb.AnyValue_StringValue{StringValue: "test2"},
													},
												},
											},
										},
									},
								},
							},
						},
					},
				},
			},
			validateErr: validation.ErrLogsRejected,
		},
		{
			name: "invalid metrics cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"metrics":     "invalid",
					"on_mismatch": "drop",
				},
			},
			initErr: cel.ErrInvalidMetricsExpression,
		},
		{
			name: "valid metrics without cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Metrics: &metricspb.MetricsData{
					ResourceMetrics: []*metricspb.ResourceMetrics{
						{ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{}}}},
					},
				},
			},
		},
		{
			name: "valid metrics with cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"metrics":     metricsServiceIsTest,
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Metrics: &metricspb.MetricsData{
					ResourceMetrics: []*metricspb.ResourceMetrics{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test"},
										},
									},
								},
							},
							ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{}}},
						},
					},
				},
			},
		},
		{
			name: "drop metrics",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"metrics":     metricsServiceIsTest,
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Metrics: &metricspb.MetricsData{
					ResourceMetrics: []*metricspb.ResourceMetrics{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test2"},
										},
									},
								},
							},
							ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{}}},
						},
					},
				},
			},
		},
		{
			name: "reject metrics",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"metrics":     metricsServiceIsTest,
					"on_mismatch": "reject",
				},
			},
			event: domain.Event{
				Metrics: &metricspb.MetricsData{
					ResourceMetrics: []*metricspb.ResourceMetrics{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test2"},
										},
									},
								},
							},
							ScopeMetrics: []*metricspb.ScopeMetrics{{Metrics: []*metricspb.Metric{}}},
						},
					},
				},
			},
			validateErr: validation.ErrMetricsRejected,
		},
		{
			name: "invalid traces cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"traces":      "invalid",
					"on_mismatch": "drop",
				},
			},
			initErr: cel.ErrInvalidTracesExpression,
		},
		{
			name: "valid traces without cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Traces: &tracespb.TracesData{
					ResourceSpans: []*tracespb.ResourceSpans{
						{ScopeSpans: []*tracespb.ScopeSpans{{Spans: []*tracespb.Span{}}}},
					},
				},
			},
		},
		{
			name: "valid traces with cel",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"traces":      tracesServiceIsTest,
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Traces: &tracespb.TracesData{
					ResourceSpans: []*tracespb.ResourceSpans{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test"},
										},
									},
								},
							},
							ScopeSpans: []*tracespb.ScopeSpans{{Spans: []*tracespb.Span{}}},
						},
					},
				},
			},
		},
		{
			name: "drop traces",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"traces":      tracesServiceIsTest,
					"on_mismatch": "drop",
				},
			},
			event: domain.Event{
				Traces: &tracespb.TracesData{
					ResourceSpans: []*tracespb.ResourceSpans{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test2"},
										},
									},
								},
							},
							ScopeSpans: []*tracespb.ScopeSpans{{Spans: []*tracespb.Span{}}},
						},
					},
				},
			},
		},
		{
			name: "reject traces",
			spec: domain.StageSpec{
				Spec: map[string]any{
					"traces":      tracesServiceIsTest,
					"on_mismatch": "reject",
				},
			},
			event: domain.Event{
				Traces: &tracespb.TracesData{
					ResourceSpans: []*tracespb.ResourceSpans{
						{
							Resource: &resourcepb.Resource{
								Attributes: []*commonpb.KeyValue{
									{
										Key: serviceNameKey,
										Value: &commonpb.AnyValue{
											Value: &commonpb.AnyValue_StringValue{StringValue: "test2"},
										},
									},
								},
							},
							ScopeSpans: []*tracespb.ScopeSpans{{Spans: []*tracespb.Span{}}},
						},
					},
				},
			},
			validateErr: validation.ErrTracesRejected,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			stage, err := newStage(c.spec.Name, c.spec.Spec)
			require.ErrorIs(t, err, c.initErr)
			if c.initErr != nil {
				return
			}
			assert.ErrorIs(t, stage.Notify(t.Context(), &c.event), c.validateErr)
		})
	}
}

func TestCELValidatorFormatFunctionsInLogAndMetricExpressions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		signal     string
		expression string
		event      domain.Event
	}{
		{
			name:       "logs",
			signal:     "logs",
			expression: "logs.resource_logs.all(r, r.scope_logs.all(s, s.log_records.all(record, record.attributes.exists(a, a.key == 'stackit.log.type' && is_identifier(a.value.string_value)) && record.attributes.exists(a, a.key == 'stackit.resource.id' && is_uuid(a.value.string_value)))))",
			event:      validLogEvent(),
		},
		{
			name:       "metrics",
			signal:     "metrics",
			expression: "metrics.resource_metrics.all(r, r.scope_metrics.all(s, s.metrics.all(m, m.gauge.data_points.all(dp, dp.attributes.exists(a, a.key == 'stackit.visibility' && is_identifier(a.value.string_value)) && dp.attributes.exists(a, a.key == 'stackit.resource.id' && is_uuid(a.value.string_value))))))",
			event:      validMetricEvent(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			spec := map[string]any{"on_mismatch": "reject", tc.signal: tc.expression}
			stage, err := newStage("validate", spec)
			require.NoError(t, err)
			require.NoError(t, stage.Notify(t.Context(), &tc.event))
		})
	}
}

func validLogEvent() domain.Event {
	record := &logspb.LogRecord{Attributes: []*commonpb.KeyValue{
		stringAttribute("stackit.log.type", "AUDIT"),
		stringAttribute("stackit.resource.id", "01234567-89ab-cdef-0123-456789abcdef"),
	}}
	scope := &logspb.ScopeLogs{LogRecords: []*logspb.LogRecord{record}}
	resource := &logspb.ResourceLogs{ScopeLogs: []*logspb.ScopeLogs{scope}}
	return domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{resource}}}
}

func validMetricEvent() domain.Event {
	point := &metricspb.NumberDataPoint{Attributes: []*commonpb.KeyValue{
		stringAttribute("stackit.visibility", "PUBLIC_1"),
		stringAttribute("stackit.resource.id", "01234567-89ab-cdef-0123-456789abcdef"),
	}}
	metric := &metricspb.Metric{
		Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{DataPoints: []*metricspb.NumberDataPoint{point}}},
	}
	scope := &metricspb.ScopeMetrics{Metrics: []*metricspb.Metric{metric}}
	resource := &metricspb.ResourceMetrics{ScopeMetrics: []*metricspb.ScopeMetrics{scope}}
	return domain.Event{Metrics: &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{resource}}}
}

func stringAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key: key,
		Value: &commonpb.AnyValue{
			Value: &commonpb.AnyValue_StringValue{StringValue: value},
		},
	}
}

func TestCELValidatorEvaluationErrorRejects(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		expression string
	}{
		{name: "missing list index", expression: "logs.resource_logs[0].resource.attributes.size() > 0"},
		{name: "dyn result is not a bool", expression: "dyn(logs.resource_logs.size())"},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			stage, err := newStage("", map[string]any{
				"logs":        c.expression,
				"on_mismatch": "drop",
			})
			require.NoError(t, err)

			err = stage.Notify(t.Context(), &domain.Event{Logs: &logspb.LogsData{}})
			require.ErrorIs(t, err, domain.ErrEventRejected)
			assert.ErrorIs(t, err, cel.ErrEvaluation)
		})
	}
}

func TestCELValidatorRejectsANonBoolExpression(t *testing.T) {
	t.Parallel()
	for signal, c := range map[string]struct {
		expression string
		want       error
	}{
		"logs":    {"logs.resource_logs.size()", cel.ErrInvalidLogsExpression},
		"metrics": {"metrics.resource_metrics.size()", cel.ErrInvalidMetricsExpression},
		"traces":  {"traces.resource_spans.size()", cel.ErrInvalidTracesExpression},
	} {
		t.Run(signal, func(t *testing.T) {
			t.Parallel()
			_, err := newStage("", map[string]any{signal: c.expression, "on_mismatch": "reject"})
			require.ErrorIs(t, err, c.want, "a non-bool expression fails when the stage is created, not on every event")
			assert.ErrorIs(t, err, celenv.ErrNotBool)
		})
	}
}

func TestCELValidatorRejectsUnknownVariable(t *testing.T) {
	t.Parallel()

	_, err := newStage("", map[string]any{
		"logs":        "event.Logs != null",
		"on_mismatch": "reject",
	})
	assert.ErrorIs(t, err, cel.ErrInvalidLogsExpression)
}

func TestCELValidatorDropDoesNotMutateEvent(t *testing.T) {
	t.Parallel()

	stage, err := newStage("", map[string]any{
		"logs":        "false",
		"on_mismatch": "drop",
	})
	assert.NoError(t, err)

	logs := &logspb.LogsData{}
	metrics := &metricspb.MetricsData{}
	event := &domain.Event{Logs: logs, Metrics: metrics}

	assert.NoError(t, stage.Notify(t.Context(), event))
	assert.Same(t, logs, event.Logs)
	assert.Same(t, metrics, event.Metrics)
}

// Validation has the functions every CEL expression in TRAM has.
func TestCELValidatorSharedFunctions(t *testing.T) {
	t.Parallel()
	event := func() *domain.Event {
		return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
				Key:   "service.name",
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "Shop"}},
			}}},
		}}}}
	}
	cases := []struct {
		expression string
		valid      bool
	}{
		{"logs.resource_logs.all(r, attr(r.resource.attributes, 'service.name').lowerAscii() == 'shop')", true},
		{"logs.resource_logs.all(r, r.resource.attributes.get_attr('service.name') == 'Shop')", true},
		{"logs.resource_logs.all(r, attr(r.resource.attributes, 'missing') != null)", false},
	}
	for _, tc := range cases {
		t.Run(tc.expression, func(t *testing.T) {
			t.Parallel()
			stage, err := newStage("", map[string]any{"logs": tc.expression, "on_mismatch": "reject"})
			require.NoError(t, err)
			err = stage.Notify(t.Context(), event())
			if tc.valid {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

// A drop removes only the mismatching signal: the kept ones are forwarded
// unchanged, so a subscriber can tell a drop from a forward.
func TestCELValidatorDropForwardsOnlyTheKeptSignals(t *testing.T) {
	t.Parallel()

	stage, err := newStage("", map[string]any{
		"logs":        "false",
		"metrics":     metricsServiceIsTest,
		"on_mismatch": "drop",
	})
	require.NoError(t, err)
	sub := &subscriber{}
	require.NoError(t, stage.Subscribe(sub))

	metrics := metricsWithService("test")
	require.NoError(t, stage.Notify(t.Context(), &domain.Event{Logs: &logspb.LogsData{}, Metrics: metrics}))

	require.Len(t, sub.events, 1, "the kept signals are forwarded")
	forwarded := sub.events[0]
	assert.Nil(t, forwarded.Logs, "the mismatching signal is dropped")
	assert.Same(t, metrics, forwarded.Metrics, "the kept signal passes unchanged")
}

// Nothing is forwarded when every signal of the event mismatches.
func TestCELValidatorDropOfEverySignalForwardsNothing(t *testing.T) {
	t.Parallel()

	stage, err := newStage("", map[string]any{
		"logs":        "false",
		"metrics":     "false",
		"on_mismatch": "drop",
	})
	require.NoError(t, err)
	sub := &subscriber{}
	require.NoError(t, stage.Subscribe(sub))

	require.NoError(t, stage.Notify(t.Context(), &domain.Event{
		Logs:    &logspb.LogsData{},
		Metrics: metricsWithService("test"),
	}))
	assert.Empty(t, sub.events, "nothing is forwarded when every signal mismatches")
}

func metricsWithService(name string) *metricspb.MetricsData {
	return &metricspb.MetricsData{ResourceMetrics: []*metricspb.ResourceMetrics{{
		Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
			Key:   serviceNameKey,
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: name}},
		}}},
	}}}
}

// subscriber records the events the stage forwards.
type subscriber struct {
	events []*domain.Event
}

func (s *subscriber) Name() string { return "collector" }
func (s *subscriber) From() string { return "" }
func (s *subscriber) Stop() error  { return nil }
func (s *subscriber) Notify(_ context.Context, event *domain.Event) error {
	s.events = append(s.events, event)
	return nil
}
