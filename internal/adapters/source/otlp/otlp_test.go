// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package otlp_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/source/otlp"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/source/base"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	jsonContentType     = "application/json"
	logsPath            = "/v1/logs"
	contentTypeHeader   = "Content-Type"
	protobufContentType = "application/x-protobuf"
)

type recorder struct {
	events []*domain.Event
	err    error
}

func (r *recorder) Name() string { return "recorder" }
func (r *recorder) From() string { return "otlp" }
func (r *recorder) Stop() error  { return nil }
func (r *recorder) Notify(_ context.Context, e *domain.Event) error {
	r.events = append(r.events, e)
	return r.err
}

func newSource(t *testing.T, subscriberErr error) (*otlp.OTLP, *recorder) {
	t.Helper()

	src, err := base.New[otlp.Spec]("otlp", map[string]any{"http_port": 1}, validator.New())
	require.NoError(t, err)
	rec := &recorder{err: subscriberErr}
	require.NoError(t, src.Subscribe(rec))
	return otlp.NewWithoutListener(src, otlp.DefaultDeliveryTimeout), rec
}

func zstded(t *testing.T, data []byte) []byte {
	t.Helper()
	compress, err := compression.Compressor(compression.Zstd)
	require.NoError(t, err)
	out, err := compress(data)
	require.NoError(t, err)
	return out
}

func gzipped(t *testing.T, data []byte) []byte {
	t.Helper()

	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	_, err := gz.Write(data)
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	return buf.Bytes()
}

func TestHandleLogs(t *testing.T) {
	t.Parallel()

	valid, err := proto.Marshal(&logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{}}})
	require.NoError(t, err)

	cases := []struct {
		name            string
		body            []byte
		contentType     string
		contentEncoding string
		subscriberErr   error
		expectStatus    int
		expectEvents    int
	}{
		{name: "valid", body: valid, expectStatus: http.StatusOK, expectEvents: 1},
		{
			name:         "protobuf content type",
			body:         valid,
			contentType:  protobufContentType,
			expectStatus: http.StatusOK,
			expectEvents: 1,
		},
		{
			name:         "protobuf content type alias",
			body:         valid,
			contentType:  "application/protobuf",
			expectStatus: http.StatusOK,
			expectEvents: 1,
		},
		{
			name:         "unsupported content type",
			body:         valid,
			contentType:  "text/plain",
			expectStatus: http.StatusUnsupportedMediaType,
		},
		{name: "malformed", body: []byte{0xff, 0xff, 0xff}, expectStatus: http.StatusUnprocessableEntity},
		{
			name:         "malformed JSON",
			body:         []byte(`{"resourceLogs": [`),
			contentType:  jsonContentType,
			expectStatus: http.StatusUnprocessableEntity,
		},
		{
			name:         "JSON trace ID that is not hex",
			body:         []byte(`{"resourceLogs":[{"scopeLogs":[{"logRecords":[{"traceId":"not hex"}]}]}]}`),
			contentType:  jsonContentType,
			expectStatus: http.StatusUnprocessableEntity,
		},
		{name: "too large", body: make([]byte, otlp.MaxBodyBytes+1), expectStatus: http.StatusRequestEntityTooLarge},
		{
			name:            "gzip",
			body:            gzipped(t, valid),
			contentEncoding: "gzip",
			expectStatus:    http.StatusOK,
			expectEvents:    1,
		},
		{
			// Small when compressed, too large when decompressed.
			name:            "gzip too large when decompressed",
			body:            gzipped(t, make([]byte, otlp.MaxBodyBytes+1)),
			contentEncoding: "gzip",
			expectStatus:    http.StatusRequestEntityTooLarge,
		},
		{
			name:            "malformed gzip",
			body:            valid,
			contentEncoding: "gzip",
			expectStatus:    http.StatusUnprocessableEntity,
		},
		{
			name:            "zstd",
			body:            zstded(t, valid),
			contentEncoding: "zstd",
			expectStatus:    http.StatusOK,
			expectEvents:    1,
		},
		{
			name:            "zstd too large when decompressed",
			body:            zstded(t, make([]byte, otlp.MaxBodyBytes+1)),
			contentEncoding: "zstd",
			expectStatus:    http.StatusRequestEntityTooLarge,
		},
		{
			name:            "malformed zstd",
			body:            valid,
			contentEncoding: "zstd",
			expectStatus:    http.StatusUnprocessableEntity,
		},
		{
			name:            "unsupported content encoding",
			body:            valid,
			contentEncoding: "br",
			expectStatus:    http.StatusUnsupportedMediaType,
		},
		{
			name:          "rejected",
			body:          valid,
			subscriberErr: domain.ErrEventRejected,
			expectStatus:  http.StatusUnprocessableEntity,
			expectEvents:  1,
		},
		{
			name:          "delivery failed",
			body:          valid,
			subscriberErr: errors.New("sink unavailable"),
			expectStatus:  http.StatusServiceUnavailable,
			expectEvents:  1,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			o, rec := newSource(t, c.subscriberErr)

			r := httptest.NewRequest(http.MethodPost, logsPath, bytes.NewReader(c.body))
			if c.contentType != "" {
				r.Header.Set(contentTypeHeader, c.contentType)
			}
			if c.contentEncoding != "" {
				r.Header.Set("Content-Encoding", c.contentEncoding)
			}
			w := httptest.NewRecorder()
			otlp.HandleLogs(o, w, r)

			assert.Equal(t, c.expectStatus, w.Code)
			assert.Len(t, rec.events, c.expectEvents)

			retryAfter := ""
			if c.expectStatus == http.StatusServiceUnavailable {
				retryAfter = "5"
			}
			assert.Equal(t, retryAfter, w.Header().Get("Retry-After"), "only retriable responses say when to retry")
		})
	}
}

func TestHandleLogsProtobufResponse(t *testing.T) {
	t.Parallel()

	o, _ := newSource(t, nil)
	body, err := proto.Marshal(&logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{}}})
	require.NoError(t, err)

	r := httptest.NewRequest(http.MethodPost, logsPath, bytes.NewReader(body))
	r.Header.Set(contentTypeHeader, protobufContentType)
	w := httptest.NewRecorder()
	otlp.HandleLogs(o, w, r)

	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, protobufContentType, w.Header().Get(contentTypeHeader))
	assert.Empty(t, w.Body.Bytes(), "an empty response message encodes to no bytes")
}

func TestHandleLogsJSON(t *testing.T) {
	t.Parallel()

	const (
		traceID = "5B8EFFF798038103D269B633813FC60C"
		spanID  = "eee19b7ec3c1b174"
	)
	body := `{"resourceLogs":[{"scopeLogs":[{"logRecords":[{
		"traceId": "` + traceID + `",
		"spanId": "` + spanID + `",
		"severityNumber": 9,
		"timeUnixNano": "1700000000000000001",
		"body": {"stringValue": "hello"},
		"unknownField": true
	}]}]}]}`

	o, rec := newSource(t, nil)
	r := httptest.NewRequest(http.MethodPost, logsPath, bytes.NewReader([]byte(body)))
	r.Header.Set(contentTypeHeader, "application/json; charset=utf-8")
	w := httptest.NewRecorder()
	otlp.HandleLogs(o, w, r)

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	//nolint:testifylint // A content type, not a JSON document.
	assert.Equal(t, jsonContentType, w.Header().Get(contentTypeHeader))
	assert.JSONEq(t, "{}", w.Body.String())

	require.Len(t, rec.events, 1)
	record := rec.events[0].Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords()[0]
	expectTraceID, err := hex.DecodeString(traceID)
	require.NoError(t, err)
	expectSpanID, err := hex.DecodeString(spanID)
	require.NoError(t, err)
	assert.Equal(t, expectTraceID, record.GetTraceId())
	assert.Equal(t, expectSpanID, record.GetSpanId())
	assert.Equal(t, logspb.SeverityNumber_SEVERITY_NUMBER_INFO, record.GetSeverityNumber())
	assert.Equal(t, uint64(1700000000000000001), record.GetTimeUnixNano())
	assert.Equal(t, "hello", record.GetBody().GetStringValue())
}

// The event carries the size of the request as received and decoded, which
// the core records per source.
func TestHandleLogsRecordsRequestSize(t *testing.T) {
	t.Parallel()

	body, err := proto.Marshal(&logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{
		{
			ScopeLogs: []*logspb.ScopeLogs{
				{LogRecords: []*logspb.LogRecord{{SeverityText: "INFO"}, {SeverityText: "INFO"}}},
			},
		},
	}})
	require.NoError(t, err)
	compressed := gzipped(t, body)

	cases := []struct {
		name     string
		body     []byte
		encoding string
		expected domain.Request
	}{
		{name: "uncompressed", body: body, expected: domain.Request{
			Encoding: "identity", WireBytes: len(body), DecodedBytes: len(body),
		}},
		{name: "gzip", body: compressed, encoding: "gzip", expected: domain.Request{
			Encoding: "gzip", WireBytes: len(compressed), DecodedBytes: len(body),
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			o, rec := newSource(t, nil)
			r := httptest.NewRequest(http.MethodPost, logsPath, bytes.NewReader(c.body))
			r.Header.Set(contentTypeHeader, protobufContentType)
			if c.encoding != "" {
				r.Header.Set("Content-Encoding", c.encoding)
			}
			w := httptest.NewRecorder()
			otlp.HandleLogs(o, w, r)

			require.Equal(t, http.StatusOK, w.Code)
			require.Len(t, rec.events, 1)
			require.NotNil(t, rec.events[0].Request)
			assert.Equal(t, c.expected, *rec.events[0].Request)
		})
	}
}
