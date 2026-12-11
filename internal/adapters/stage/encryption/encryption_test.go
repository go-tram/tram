// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package encryption_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/crypto/sealed"
	"github.com/go-tram/tram/internal/adapters/stage/encryption"
	"github.com/go-tram/tram/internal/core/domain"
)

// key is a base64-encoded 32-byte test key: "0123456789abcdef0123456789abcdef".
const key = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="

type capture struct{ events []*domain.Event }

func (c *capture) Name() string { return "capture" }
func (c *capture) From() string { return "encryption" }
func (c *capture) Stop() error  { return nil }
func (c *capture) Notify(_ context.Context, e *domain.Event) error {
	c.events = append(c.events, e)
	return nil
}

// localSpec encrypts the given fields of log records with a local key.
func localSpec(logFields ...string) map[string]any {
	return specWith(map[string]any{"logs": logFields})
}

func specWith(fields map[string]any) map[string]any {
	return map[string]any{
		"driver": "local",
		"local":  map[string]any{"key": key},
		"fields": fields,
	}
}

func newEncryption(t *testing.T, spec map[string]any) (*encryption.Encryption, *capture) {
	t.Helper()
	s, err := encryption.New(domain.StageSpec{Name: "enc", From: "source", Spec: spec}, validator.New(), slog.Default())
	require.NoError(t, err)
	c := &capture{}
	require.NoError(t, s.Subscribe(c))
	return s, c
}

func str(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func logEvent(records ...*logspb.LogRecord) *domain.Event {
	return &domain.Event{Logs: &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  &resourcepb.Resource{Attributes: []*commonpb.KeyValue{str("service.name", "shop")}},
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: records}},
	}}}}
}

func records(e *domain.Event) []*logspb.LogRecord {
	return e.Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()
}

func keys(attrs []*commonpb.KeyValue) []string {
	out := make([]string, 0, len(attrs))
	for _, a := range attrs {
		out = append(out, a.GetKey())
	}
	return out
}

func valueOf(attrs []*commonpb.KeyValue, key string) *commonpb.AnyValue {
	for _, a := range attrs {
		if a.GetKey() == key {
			return a.GetValue()
		}
	}
	return nil
}

func TestTakesListedFieldsIntoTheTarget(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, localSpec("body", `attributes["user.email"]`, `attributes["client.ip"]`))

	in := logEvent(&logspb.LogRecord{
		SeverityText: "INFO",
		Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "login failed"}},
		Attributes: []*commonpb.KeyValue{
			str("tenant", "t1"),
			str("user.email", "a@b.c"),
			str("client.ip", "203.0.113.1"),
		},
	})
	require.NoError(t, s.Notify(context.Background(), in))
	require.Len(t, out.events, 1)

	record := records(out.events[0])[0]
	assert.Nil(t, record.GetBody(), "the body moves into the bundle")
	assert.Equal(t, []string{"tenant", encryption.DefaultTarget}, keys(record.GetAttributes()))
	assert.Equal(t, "INFO", record.GetSeverityText())

	value := valueOf(record.GetAttributes(), encryption.DefaultTarget).GetStringValue()
	jwe, err := sealed.ParseJWE(value)
	require.NoError(t, err)
	assert.Equal(t, "A256KW", jwe.Header.Alg)
	assert.Equal(t, "A256GCM", jwe.Header.Enc)
	assert.Contains(t, jwe.Header.Kid, "local:sha256:")
	assert.Equal(t, encryption.DefaultTarget, jwe.Header.Target)
	assert.Equal(t, sealed.SignalLogs, jwe.Header.Signal)
	assert.Len(t, jwe.WrappedKey, 40, "the data key, wrapped with the local key")
	assert.NotContains(t, value, "a@b.c")
}

func TestTargetNameIsConfigurable(t *testing.T) {
	t.Parallel()
	spec := localSpec(`attributes["secret"]`)
	spec["target"] = "stackit.encrypted.data"
	s, out := newEncryption(t, spec)

	require.NoError(t, s.Notify(context.Background(), logEvent(&logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{str("secret", "s")},
	})))
	assert.Equal(t, []string{"stackit.encrypted.data"}, keys(records(out.events[0])[0].GetAttributes()))
}

func TestEveryEntryGetsATarget(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, localSpec(`attributes["secret"]`))

	require.NoError(t, s.Notify(context.Background(), logEvent(
		&logspb.LogRecord{Attributes: []*commonpb.KeyValue{str("secret", "s")}},
		&logspb.LogRecord{Attributes: []*commonpb.KeyValue{str("other", "o")}},
	)))
	got := records(out.events[0])
	with := valueOf(got[0].GetAttributes(), encryption.DefaultTarget)
	without := valueOf(got[1].GetAttributes(), encryption.DefaultTarget)
	require.NotNil(t, with)
	require.NotNil(t, without, "an entry without the fields still gets the target")
	assert.Equal(t, []string{"other", encryption.DefaultTarget}, keys(got[1].GetAttributes()))
}

func TestEncryptsValuesOfAnyType(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, localSpec("body", `attributes["count"]`))

	require.NoError(t, s.Notify(context.Background(), logEvent(&logspb.LogRecord{
		Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{
			Values: []*commonpb.KeyValue{str("msg", "structured")},
		}}},
		Attributes: []*commonpb.KeyValue{
			{Key: "count", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 3}}},
		},
	})))
	assert.Equal(t, []string{encryption.DefaultTarget}, keys(records(out.events[0])[0].GetAttributes()))
}

func TestInputStaysUntouched(t *testing.T) {
	t.Parallel()
	s, _ := newEncryption(t, localSpec("body", `attributes["a"]`))
	in := logEvent(&logspb.LogRecord{
		Body:       &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "x"}},
		Attributes: []*commonpb.KeyValue{str("a", "1"), str("b", "2")},
	})
	original := proto.Clone(in.Logs)
	require.NoError(t, s.Notify(context.Background(), in))
	assert.True(t, proto.Equal(original, in.Logs), "the stage must not modify its input")
}

func TestSignalsWithoutFieldsPassUnchanged(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, localSpec(`attributes["a"]`))
	metrics := &metricspb.MetricsData{}
	traces := &tracepb.TracesData{}
	require.NoError(t, s.Notify(context.Background(), &domain.Event{Metrics: metrics, Traces: traces}))
	assert.Same(t, metrics, out.events[0].Metrics)
	assert.Same(t, traces, out.events[0].Traces)
}

func TestEncryptsSpansAndEveryDataPointType(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, specWith(map[string]any{
		"metrics": []string{`attributes["customer"]`},
		"traces":  []string{`attributes["db.statement"]`},
	}))
	point := func() []*commonpb.KeyValue { return []*commonpb.KeyValue{str("customer", "c1"), str("region", "eu")} }
	in := &domain.Event{
		Traces: &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{{
			Spans: []*tracepb.Span{{Name: "query", Attributes: []*commonpb.KeyValue{str("db.statement", "SELECT")}}},
		}}}}},
		Metrics: &metricspb.MetricsData{
			ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{
					{Name: "g", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
						DataPoints: []*metricspb.NumberDataPoint{{Attributes: point()}},
					}}},
					{Name: "s", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
						IsMonotonic: true, DataPoints: []*metricspb.NumberDataPoint{{Attributes: point()}},
					}}},
					{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
						DataPoints: []*metricspb.HistogramDataPoint{{Attributes: point(), Count: 2}},
					}}},
					{
						Name: "e",
						Data: &metricspb.Metric_ExponentialHistogram{
							ExponentialHistogram: &metricspb.ExponentialHistogram{
								DataPoints: []*metricspb.ExponentialHistogramDataPoint{{Attributes: point(), Scale: 3}},
							},
						},
					},
					{Name: "q", Data: &metricspb.Metric_Summary{Summary: &metricspb.Summary{
						DataPoints: []*metricspb.SummaryDataPoint{{Attributes: point(), Count: 4}},
					}}},
				},
			}}}},
		},
	}
	require.NoError(t, s.Notify(context.Background(), in))

	span := out.events[0].Traces.GetResourceSpans()[0].GetScopeSpans()[0].GetSpans()[0]
	assert.Equal(t, "query", span.GetName())
	assert.Equal(t, []string{encryption.DefaultTarget}, keys(span.GetAttributes()))

	want := []string{"region", encryption.DefaultTarget}
	metrics := out.events[0].Metrics.GetResourceMetrics()[0].GetScopeMetrics()[0].GetMetrics()
	assert.Equal(t, want, keys(metrics[0].GetGauge().GetDataPoints()[0].GetAttributes()))
	assert.Equal(t, want, keys(metrics[1].GetSum().GetDataPoints()[0].GetAttributes()))
	assert.True(t, metrics[1].GetSum().GetIsMonotonic())
	assert.Equal(t, want, keys(metrics[2].GetHistogram().GetDataPoints()[0].GetAttributes()))
	assert.Equal(t, uint64(2), metrics[2].GetHistogram().GetDataPoints()[0].GetCount())
	assert.Equal(t, want, keys(metrics[3].GetExponentialHistogram().GetDataPoints()[0].GetAttributes()))
	assert.Equal(t, int32(3), metrics[3].GetExponentialHistogram().GetDataPoints()[0].GetScale())
	assert.Equal(t, want, keys(metrics[4].GetSummary().GetDataPoints()[0].GetAttributes()))
}

func TestEntryWithTheTargetRejectsEvent(t *testing.T) {
	t.Parallel()
	s, out := newEncryption(t, localSpec(`attributes["a"]`))
	err := s.Notify(context.Background(), logEvent(&logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{str(encryption.DefaultTarget, "encrypted already")},
	}))
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorIs(t, err, sealed.ErrTargetPresent)
	assert.Empty(t, out.events)
}

func TestNewRefusesBadSpecs(t *testing.T) {
	t.Parallel()
	withTarget := localSpec(`attributes["a"]`)
	withTarget["target"] = "has space"
	badDriver := localSpec(`attributes["a"]`)
	badDriver["driver"] = "vault"

	cases := []struct {
		name string
		spec map[string]any
		want error
	}{
		{"no fields", specWith(map[string]any{}), encryption.ErrNoFields},
		{"body of spans", specWith(map[string]any{"traces": []string{"body"}}), sealed.ErrBodyNotLogs},
		{"bare key", localSpec("user.email"), sealed.ErrInvalidField},
		{"target as field", localSpec(`attributes["tram.encrypted"]`), sealed.ErrTargetListed},
		{"invalid target", withTarget, sealed.ErrInvalidTarget},
		{"unknown driver", badDriver, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := encryption.New(
				domain.StageSpec{Name: "enc", From: "source", Spec: tc.spec},
				validator.New(),
				slog.Default(),
			)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			}
		})
	}
}
