// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

//nolint:testpackage // The fixture injects an in-memory driver through newSink.
package objectstorage

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/driver"
	contract "github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

const memoryDriver = "memory"

type uploadedObject struct {
	key         string
	contentType string
	encoding    string
	body        []byte
	hasDeadline bool
	deadline    time.Time
}

// objectStore is an in-memory store and the driver that returns it.
type objectStore struct {
	mu   sync.Mutex
	puts []uploadedObject
	// fail, when set, returns the error of an upload to the key.
	fail func(key string) error
}

func (s *objectStore) NewStore(map[string]any) (contract.Store, error) { return s, nil }

func (s *objectStore) Location() string { return "memory://test/" }

// CheckKey refuses keys with "invalid" in them.
func (s *objectStore) CheckKey(key string) error {
	if strings.Contains(key, "invalid") {
		return errors.New("invalid key")
	}
	return nil
}

func (s *objectStore) Put(ctx context.Context, object contract.Object) error {
	if s.fail != nil {
		if err := s.fail(object.Key); err != nil {
			return err
		}
	}
	s.mu.Lock()
	deadline, hasDeadline := ctx.Deadline()
	s.puts = append(s.puts, uploadedObject{
		key:         object.Key,
		contentType: object.ContentType,
		encoding:    object.ContentEncoding,
		body:        object.Body,
		hasDeadline: hasDeadline,
		deadline:    deadline,
	})
	s.mu.Unlock()
	return nil
}

func (s *objectStore) Close() error { return nil }

func (s *objectStore) objects() []uploadedObject {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]uploadedObject(nil), s.puts...)
}

func newLogSink(
	t *testing.T,
	store *objectStore,
	expression, compression string,
	appendUUID bool,
	timeout string,
) *Sink {
	t.Helper()
	spec := validSpec(map[string]any{"logs": expression})
	spec["compression"] = compression
	spec["filename_append_uuid"] = appendUUID
	spec["timeout"] = timeout
	return newTestSink(t, store, spec)
}

func validSpec(keys map[string]any) map[string]any {
	return map[string]any{
		"driver":     memoryDriver,
		memoryDriver: map[string]any{},
		"object_key": keys,
	}
}

func newTestSink(t *testing.T, store *objectStore, spec map[string]any) *Sink {
	t.Helper()
	sink, err := build(store, spec)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sink.Stop()) })
	return sink
}

func build(store *objectStore, spec map[string]any) (*Sink, error) {
	return newSink(
		domain.SinkSpec{Name: "archive", From: "source", Type: Type, Spec: spec},
		validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
		driver.Set[contract.Driver]{memoryDriver: store}, domain.LineContext{},
	)
}

func TestNewRejectsInvalidSpec(t *testing.T) {
	t.Parallel()

	cases := []struct {
		field string
		value any
	}{
		{"driver", "unknown"},
		{memoryDriver, "not an object"},
		{"s3", map[string]any{}},
		{"object_key", map[string]any{}},
		{"object_key", map[string]any{"logs": "unknown_variable"}},
		{"filename_extension", "folder/pb"},
		{"timeout", "-1s"},
		{"compression", "unsupported"},
	}
	for _, tt := range cases {
		t.Run(tt.field, func(t *testing.T) {
			t.Parallel()
			spec := validSpec(map[string]any{"logs": `"logs"`})
			spec[tt.field] = tt.value
			sink, err := build(&objectStore{}, spec)
			require.Error(t, err)
			require.Nil(t, sink)
		})
	}
}

func TestNotifyGzipCompressesObjectsAcrossSinks(t *testing.T) {
	t.Parallel()
	store := &objectStore{}

	bodies := []string{"one", "a different payload"}
	for _, body := range bodies {
		sink := newLogSink(t, store, `"logs/" + resource.attributes.get_attr("service.name")`, "gzip", false, "")
		require.NoError(t, sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", body)}))
	}

	objects := store.objects()
	require.Len(t, objects, len(bodies))
	for i, object := range objects {
		require.Equal(t, "gzip", object.encoding)
		require.Equal(t, "logs/api.pb.gz", object.key)
		reader, err := gzip.NewReader(bytes.NewReader(object.body))
		require.NoError(t, err)
		data, readErr := io.ReadAll(reader)
		require.NoError(t, reader.Close())
		require.NoError(t, readErr)
		var logs logspb.LogsData
		require.NoError(t, proto.Unmarshal(data, &logs))
		record := logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()[0]
		require.Equal(t, bodies[i], record.GetBody().GetStringValue())
	}
}

func TestUploadTimeoutConfiguration(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name             string
		timeout          string
		wantDeadline     bool
		maximumRemaining time.Duration
	}{
		{name: "default", wantDeadline: true, maximumRemaining: 5 * time.Second},
		{name: "disabled", timeout: "0s"},
		{name: "configured", timeout: "1s", wantDeadline: true, maximumRemaining: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := &objectStore{}
			sink := newLogSink(t, store, `"logs/"`, "none", false, tt.timeout)
			require.NoError(t, sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one")}))

			objects := store.objects()
			require.Len(t, objects, 1)
			require.Equal(t, tt.wantDeadline, objects[0].hasDeadline)
			if tt.wantDeadline {
				remaining := time.Until(objects[0].deadline)
				require.Positive(t, remaining)
				require.LessOrEqual(t, remaining, tt.maximumRemaining)
			}
		})
	}
}

func TestNotifyGroupsLogsByObjectKeyExpression(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	sink := newLogSink(
		t,
		store,
		`"logs/" + resource.attributes.get_attr("service.name") + "/" + timefmt("%Y")`,
		"none",
		true,
		"",
	)

	err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one", "api", "two", "worker", "three")})
	require.NoError(t, err)

	objects := store.objects()
	require.Len(t, objects, 2)
	byService := make(map[string][]string)
	for _, object := range objects {
		require.Empty(t, object.encoding)
		require.Equal(t, "application/x-protobuf", object.contentType)
		require.True(t, strings.HasSuffix(object.key, ".pb"))
		require.Len(t, strings.Split(object.key, "/"), 3)
		var data logspb.LogsData
		require.NoError(t, proto.Unmarshal(object.body, &data))
		for _, resourceLogs := range data.GetResourceLogs() {
			service := getStringAttr(resourceLogs.GetResource().GetAttributes(), "service.name")
			require.True(t, strings.HasPrefix(object.key, "logs/"+service+"/"))
			for _, scopeLogs := range resourceLogs.GetScopeLogs() {
				for _, record := range scopeLogs.GetLogRecords() {
					byService[service] = append(byService[service], record.GetBody().GetStringValue())
				}
			}
		}
	}
	require.Equal(t, []string{"one", "two"}, byService["api"])
	require.Equal(t, []string{"three"}, byService["worker"])
}

func TestObjectNameAppendsUUIDByDefault(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	sink := newTestSink(t, store, validSpec(map[string]any{"logs": `"logs/"`}))
	for range 2 {
		require.NoError(t, sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one")}))
	}

	objects := store.objects()
	require.Len(t, objects, 2)
	require.NotEqual(t, objects[0].key, objects[1].key)
	for _, object := range objects {
		require.Regexp(t, `^logs/[0-9a-f-]{36}\.pb$`, object.key)
	}
}

func TestNotifyRejectsInvalidObjectKey(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	sink := newLogSink(t, store, `record.severity_number > 0`, "none", false, "")

	err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one")})
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.Empty(t, store.objects())
}

func TestNotifyRejectsKeysTheStoreRefuses(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	sink := newTestSink(t, store, validSpec(map[string]any{
		"logs": `"logs/" + resource.attributes.get_attr("service.name") + "/"`,
	}))

	// The valid group is not uploaded either: every key is checked before the first upload.
	err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one", "invalid", "two")})
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.Empty(t, store.objects())
}

func TestNotifyClassifiesUploadErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		rejected bool
	}{
		{name: "rejected", err: fmt.Errorf("%w: key refused", contract.ErrRejected), rejected: true},
		{name: "temporary", err: errors.New("connection refused")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			store := &objectStore{fail: func(string) error { return tt.err }}
			sink := newTestSink(t, store, validSpec(map[string]any{"logs": `"logs/"`}))

			err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "one")})
			require.ErrorIs(t, err, tt.err)
			require.Equal(t, tt.rejected, errors.Is(err, domain.ErrEventRejected))
		})
	}
}

func TestNotifyUploadsObjectsConcurrently(t *testing.T) {
	t.Parallel()
	const services = 3
	var started sync.WaitGroup
	started.Add(services)
	store := &objectStore{fail: func(string) error {
		// Every upload waits until all have started, which only succeeds if they run concurrently.
		started.Done()
		waited := make(chan struct{})
		go func() { started.Wait(); close(waited) }()
		select {
		case <-waited:
			return nil
		case <-time.After(5 * time.Second):
			return errors.New("uploads did not run concurrently")
		}
	}}
	sink := newTestSink(t, store, validSpec(map[string]any{
		"logs": `"logs/" + resource.attributes.get_attr("service.name") + "/"`,
	}))

	err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("a", "one", "b", "two", "c", "three")})
	require.NoError(t, err)
	require.Len(t, store.objects(), services)
}

func TestNotifyRetriesEventWhenAnyUploadFailsTemporarily(t *testing.T) {
	t.Parallel()
	store := &objectStore{fail: func(key string) error {
		if strings.HasPrefix(key, "logs/bad/") {
			return fmt.Errorf("%w: key refused", contract.ErrRejected)
		}
		return errors.New("slow down")
	}}
	sink := newTestSink(t, store, validSpec(map[string]any{
		"logs": `"logs/" + resource.attributes.get_attr("service.name") + "/"`,
	}))

	err := sink.Notify(t.Context(), &domain.Event{Logs: testLogs("bad", "one", "good", "two")})
	require.Error(t, err)
	require.NotErrorIs(t, err, domain.ErrEventRejected)
}

func TestNotifyRejectsCollidingSignalKeys(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	spec := validSpec(map[string]any{"logs": `"same"`, "traces": `"same"`})
	spec["filename_append_uuid"] = false
	sink := newTestSink(t, store, spec)

	err := sink.Notify(t.Context(), &domain.Event{
		Logs: testLogs("api", "one"),
		Traces: &tracepb.TracesData{ResourceSpans: []*tracepb.ResourceSpans{
			{ScopeSpans: []*tracepb.ScopeSpans{{Spans: []*tracepb.Span{{Name: "span"}}}}},
		}},
	})
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorContains(t, err, "resolve to the same object key")
	require.Empty(t, store.objects())
}

func testLogs(serviceAndBody ...string) *logspb.LogsData {
	var resourceLogs []*logspb.ResourceLogs
	for i := 0; i+1 < len(serviceAndBody); i += 2 {
		service, body := serviceAndBody[i], serviceAndBody[i+1]
		resourceLogs = append(resourceLogs, &logspb.ResourceLogs{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{stringAttribute("service.name", service)}},
			ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
				Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: body}},
			}}}},
		})
	}
	return &logspb.LogsData{ResourceLogs: resourceLogs}
}

func stringAttribute(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func getStringAttr(attributes []*commonpb.KeyValue, key string) string {
	for _, attribute := range attributes {
		if attribute.GetKey() == key {
			return attribute.GetValue().GetStringValue()
		}
	}
	return ""
}

func TestZstdObjects(t *testing.T) {
	t.Parallel()
	store := &objectStore{}
	sink := newLogSink(t, store, `"logs/" + resource.attributes.get_attr("service.name")`, "zstd", false, "")
	require.NoError(t, sink.Notify(t.Context(), &domain.Event{Logs: testLogs("api", "zstd payload")}))

	objects := store.objects()
	require.Len(t, objects, 1)
	require.Equal(t, "zstd", objects[0].encoding)
	require.Equal(t, "logs/api.pb.zst", objects[0].key)
	data, err := compression.Decompress(objects[0].body)
	require.NoError(t, err)
	var logs logspb.LogsData
	require.NoError(t, proto.Unmarshal(data, &logs))
	record := logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()[0]
	require.Equal(t, "zstd payload", record.GetBody().GetStringValue())
}
