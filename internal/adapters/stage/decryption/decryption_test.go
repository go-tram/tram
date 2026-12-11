// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package decryption_test

import (
	"context"
	"encoding/base64"
	"log/slog"
	"slices"
	"strings"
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
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/go-tram/tram/internal/adapters/crypto/sealed"
	"github.com/go-tram/tram/internal/adapters/stage/decryption"
	"github.com/go-tram/tram/internal/adapters/stage/encryption"
	"github.com/go-tram/tram/internal/core/domain"
)

// key and otherKey are base64-encoded 32-byte test keys:
// "0123456789abcdef0123456789abcdef" and "fedcba9876543210fedcba9876543210".
const (
	key      = "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
	otherKey = "ZmVkY2JhOTg3NjU0MzIxMGZlZGNiYTk4NzY1NDMyMTA="
)

type capture struct{ events []*domain.Event }

func (c *capture) Name() string { return "capture" }
func (c *capture) From() string { return "decryption" }
func (c *capture) Stop() error  { return nil }
func (c *capture) Notify(_ context.Context, e *domain.Event) error {
	c.events = append(c.events, e)
	return nil
}

// allFields encrypts some fields of every signal.
func allFields() map[string]any {
	return map[string]any{
		"logs":    []string{"body", `attributes["user.email"]`, `attributes["count"]`},
		"metrics": []string{`attributes["customer"]`},
		"traces":  []string{`attributes["db.statement"]`},
	}
}

func encSpec(fields map[string]any) map[string]any {
	return map[string]any{"driver": "local", "local": map[string]any{"key": key}, "fields": fields}
}

func decSpec(key string) map[string]any {
	return map[string]any{"driver": "local", "local": map[string]any{"key": key}}
}

func newEncryption(t testing.TB, spec map[string]any) (*encryption.Encryption, *capture) {
	t.Helper()
	s, err := encryption.New(domain.StageSpec{Name: "enc", From: "source", Spec: spec}, validator.New(), slog.Default())
	require.NoError(t, err)
	c := &capture{}
	require.NoError(t, s.Subscribe(c))
	return s, c
}

func newDecryption(t testing.TB, spec map[string]any) (*decryption.Decryption, *capture) {
	t.Helper()
	s, err := decryption.New(domain.StageSpec{Name: "dec", From: "enc", Spec: spec}, validator.New(), slog.Default())
	require.NoError(t, err)
	c := &capture{}
	require.NoError(t, s.Subscribe(c))
	return s, c
}

// encrypt runs in through an encryption stage and returns what it passes on.
func encrypt(t testing.TB, spec map[string]any, in *domain.Event) *domain.Event {
	t.Helper()
	enc, out := newEncryption(t, spec)
	require.NoError(t, enc.Notify(context.Background(), in))
	require.Len(t, out.events, 1)
	return out.events[0]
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

func firstRecord(e *domain.Event) *logspb.LogRecord {
	return e.Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()[0]
}

// fullEvent has entries of every signal and data point type.
func fullEvent() *domain.Event {
	point := func() []*commonpb.KeyValue { return []*commonpb.KeyValue{str("customer", "c1"), str("region", "eu")} }
	return &domain.Event{
		Logs: logEvent(
			&logspb.LogRecord{
				SeverityText: "WARN",
				Body:         &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "login failed"}},
				Attributes: []*commonpb.KeyValue{
					str("user.email", "a@b.c"), str("tenant", "t1"),
					{Key: "count", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 3}}},
				},
			},
			&logspb.LogRecord{Attributes: []*commonpb.KeyValue{str("tenant", "t2")}},
		).Logs,
		Traces: &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{{ScopeSpans: []*tracepb.ScopeSpans{
			{
				Spans: []*tracepb.Span{
					{Name: "query", Attributes: []*commonpb.KeyValue{str("db.statement", "SELECT"), str("db", "pg")}},
				},
			},
		}}}},
		Metrics: &metricspb.MetricsData{
			ResourceMetrics: []*metricspb.ResourceMetrics{{ScopeMetrics: []*metricspb.ScopeMetrics{{
				Metrics: []*metricspb.Metric{
					{Name: "g", Data: &metricspb.Metric_Gauge{Gauge: &metricspb.Gauge{
						DataPoints: []*metricspb.NumberDataPoint{
							{Attributes: point(), Value: &metricspb.NumberDataPoint_AsInt{AsInt: 5}},
						},
					}}},
					{Name: "s", Data: &metricspb.Metric_Sum{Sum: &metricspb.Sum{
						IsMonotonic: true, DataPoints: []*metricspb.NumberDataPoint{{Attributes: point()}},
					}}},
					{Name: "h", Data: &metricspb.Metric_Histogram{Histogram: &metricspb.Histogram{
						DataPoints: []*metricspb.HistogramDataPoint{
							{Attributes: point(), Count: 2, BucketCounts: []uint64{1, 1}},
						},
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
}

// sorted returns a copy of m with every attribute list sorted by key:
// restored attributes come after the others, so the order may differ.
func sorted[M proto.Message](m M) M {
	c := proto.Clone(m).(M)
	sortAttributes(c.ProtoReflect())
	return c
}

func sortAttributes(m protoreflect.Message) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Message() == nil || fd.IsMap() {
			return true
		}
		if !fd.IsList() {
			sortAttributes(v.Message())
			return true
		}
		list := v.List()
		if fd.Name() == "attributes" {
			attrs := make([]*commonpb.KeyValue, list.Len())
			for i := range attrs {
				attrs[i] = list.Get(i).Message().Interface().(*commonpb.KeyValue)
			}
			slices.SortFunc(attrs, func(a, b *commonpb.KeyValue) int { return strings.Compare(a.GetKey(), b.GetKey()) })
			for i, attr := range attrs {
				list.Set(i, protoreflect.ValueOfMessage(attr.ProtoReflect()))
			}
		}
		for i := range list.Len() {
			sortAttributes(list.Get(i).Message())
		}
		return true
	})
}

func TestRoundtripRestoresEverySignal(t *testing.T) {
	t.Parallel()
	in := fullEvent()
	original := fullEvent()
	encrypted := encrypt(t, encSpec(allFields()), in)
	assert.False(t, proto.Equal(sorted(original.Logs), sorted(encrypted.Logs)))

	dec, out := newDecryption(t, decSpec(key))
	encryptedLogs := proto.Clone(encrypted.Logs)
	require.NoError(t, dec.Notify(context.Background(), encrypted))
	require.Len(t, out.events, 1)

	got := out.events[0]
	assert.True(t, proto.Equal(sorted(original.Logs), sorted(got.Logs)), "logs")
	assert.True(t, proto.Equal(sorted(original.Traces), sorted(got.Traces)), "traces")
	assert.True(t, proto.Equal(sorted(original.Metrics), sorted(got.Metrics)), "metrics")
	assert.True(t, proto.Equal(encryptedLogs, encrypted.Logs), "the decryption stage must not modify its input")
}

func TestCustomTarget(t *testing.T) {
	t.Parallel()
	enc := encSpec(map[string]any{"logs": []string{`attributes["user.email"]`}})
	enc["target"] = "stackit.encrypted.data"
	encrypted := encrypt(
		t,
		enc,
		logEvent(&logspb.LogRecord{Attributes: []*commonpb.KeyValue{str("user.email", "a@b.c")}}),
	)

	dec := decSpec(key)
	dec["target"] = "stackit.encrypted.data"
	s, out := newDecryption(t, dec)
	require.NoError(t, s.Notify(context.Background(), encrypted))
	assert.Equal(t, "a@b.c", firstRecord(out.events[0]).GetAttributes()[0].GetValue().GetStringValue())
}

func TestEntryWithoutTargetPassesThrough(t *testing.T) {
	t.Parallel()
	s, out := newDecryption(t, decSpec(key))
	in := logEvent(&logspb.LogRecord{
		Body:       &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "plain"}},
		Attributes: []*commonpb.KeyValue{str("a", "1")},
	})
	original := proto.Clone(in.Logs)
	require.NoError(t, s.Notify(context.Background(), in))
	assert.True(t, proto.Equal(original, out.events[0].Logs))
}

func TestWrongKeyRejectsEvent(t *testing.T) {
	t.Parallel()
	encrypted := encrypt(t, encSpec(allFields()), fullEvent())
	s, out := newDecryption(t, decSpec(otherKey))
	err := s.Notify(context.Background(), encrypted)
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorIs(t, err, decryption.ErrKeyMismatch)
	assert.Empty(t, out.events)
}

// rewriteTarget edits the parts of the first log record's JWE.
func rewriteTarget(t *testing.T, e *domain.Event, edit func(t *testing.T, parts []string)) {
	t.Helper()
	attr := firstRecord(e).GetAttributes()[len(firstRecord(e).GetAttributes())-1]
	require.Equal(t, encryption.DefaultTarget, attr.GetKey())
	parts := strings.Split(attr.GetValue().GetStringValue(), ".")
	require.Len(t, parts, 5)
	edit(t, parts)
	attr.Value = &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: strings.Join(parts, ".")}}
}

func TestTamperingRejectsEvent(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		edit func(t *testing.T, parts []string)
		want error
	}{
		"flipped ciphertext bit": {func(t *testing.T, parts []string) {
			raw, err := base64.RawURLEncoding.DecodeString(parts[3])
			require.NoError(t, err)
			raw[0] ^= 1
			parts[3] = base64.RawURLEncoding.EncodeToString(raw)
		}, decryption.ErrDecryptionFailed},
		"added header parameter": {func(t *testing.T, parts []string) {
			raw, err := base64.RawURLEncoding.DecodeString(parts[0])
			require.NoError(t, err)
			parts[0] = base64.RawURLEncoding.EncodeToString(append(raw[:len(raw)-1], []byte(`,"x":1}`)...))
		}, decryption.ErrDecryptionFailed},
		"other content encryption": {func(t *testing.T, parts []string) {
			raw, err := base64.RawURLEncoding.DecodeString(parts[0])
			require.NoError(t, err)
			parts[0] = base64.RawURLEncoding.EncodeToString(
				[]byte(strings.Replace(string(raw), "A256GCM", "A128GCM", 1)))
		}, decryption.ErrAlgorithmUnsupported},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			encrypted := encrypt(t, encSpec(allFields()), fullEvent())
			rewriteTarget(t, encrypted, tc.edit)
			s, _ := newDecryption(t, decSpec(key))
			err := s.Notify(context.Background(), encrypted)
			require.ErrorIs(t, err, domain.ErrEventRejected)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestTargetDoesNotOpenUnderAnotherName(t *testing.T) {
	t.Parallel()
	encrypted := encrypt(t, encSpec(allFields()), logEvent(&logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{str("user.email", "a@b.c")},
	}))
	firstRecord(encrypted).GetAttributes()[0].Key = "renamed"

	dec := decSpec(key)
	dec["target"] = "renamed"
	s, _ := newDecryption(t, dec)
	err := s.Notify(context.Background(), encrypted)
	require.ErrorIs(t, err, decryption.ErrContextMismatch)
}

func TestTargetDoesNotOpenOnAnotherSignal(t *testing.T) {
	t.Parallel()
	encrypted := encrypt(t, encSpec(allFields()), logEvent(&logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{str("user.email", "a@b.c")},
	}))
	moved := &domain.Event{Traces: &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{
		{
			ScopeSpans: []*tracepb.ScopeSpans{
				{Spans: []*tracepb.Span{{Attributes: firstRecord(encrypted).GetAttributes()}}},
			},
		},
	}}}

	s, _ := newDecryption(t, decSpec(key))
	err := s.Notify(context.Background(), moved)
	require.ErrorIs(t, err, decryption.ErrContextMismatch)
}

func TestRestoredFieldNeverOverwrites(t *testing.T) {
	t.Parallel()
	encrypted := encrypt(t, encSpec(allFields()), logEvent(&logspb.LogRecord{
		Attributes: []*commonpb.KeyValue{str("user.email", "a@b.c")},
	}))
	record := firstRecord(encrypted)
	record.Attributes = append(record.Attributes, str("user.email", "added on the way"))

	s, _ := newDecryption(t, decSpec(key))
	err := s.Notify(context.Background(), encrypted)
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorIs(t, err, sealed.ErrConflict)
}

func TestMalformedTargetRejectsEvent(t *testing.T) {
	t.Parallel()
	cases := map[string]*commonpb.AnyValue{
		"not a string": {Value: &commonpb.AnyValue_IntValue{IntValue: 1}},
		"not a JWE":    {Value: &commonpb.AnyValue_StringValue{StringValue: "plain text"}},
		"one part only": {
			Value: &commonpb.AnyValue_StringValue{StringValue: base64.StdEncoding.EncodeToString([]byte("x"))},
		},
	}
	for name, value := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s, _ := newDecryption(t, decSpec(key))
			err := s.Notify(context.Background(), logEvent(&logspb.LogRecord{
				Attributes: []*commonpb.KeyValue{{Key: decryption.DefaultTarget, Value: value}},
			}))
			require.ErrorIs(t, err, domain.ErrEventRejected)
		})
	}
}

func TestNewRefusesBadSpecs(t *testing.T) {
	t.Parallel()
	badTarget := decSpec(key)
	badTarget["target"] = "a b"
	_, err := decryption.New(domain.StageSpec{Name: "dec", Spec: badTarget}, validator.New(), slog.Default())
	require.ErrorIs(t, err, sealed.ErrInvalidTarget)

	badDriver := decSpec(key)
	badDriver["driver"] = "vault"
	_, err = decryption.New(domain.StageSpec{Name: "dec", Spec: badDriver}, validator.New(), slog.Default())
	require.Error(t, err)

	listed := decSpec(key)
	listed["attributes"] = []string{"a"}
	_, err = decryption.New(domain.StageSpec{Name: "dec", Spec: listed}, validator.New(), slog.Default())
	require.Error(t, err, "the field-by-field options are gone")
}
