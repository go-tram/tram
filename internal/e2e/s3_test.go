// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package e2e_test

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"uuid"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/containertest"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

const (
	s3TestBucket = "otlp"
	s3TestRegion = "eu-central-1"
	s3TestUser   = "admin"
	s3TestSecret = "admin123"
)

func s3Sink(endpoint string, keys map[string]any) domain.SinkSpec {
	return domain.SinkSpec{Name: "archive", Type: "object_storage", From: "in", Spec: map[string]any{
		"driver": "s3",
		"s3": map[string]any{
			"endpoint": endpoint, "bucket": s3TestBucket, "region": s3TestRegion, "force_path_style": true,
			"credentials": map[string]any{"access_key_id": s3TestUser, "secret_access_key": s3TestSecret},
		},
		"object_key": keys,
	}}
}

func TestS3SinkReportsDeliveryErrors(t *testing.T) {
	t.Parallel()
	var uploads atomic.Int32
	store := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uploads.Add(1)
		assert.Equal(t, http.MethodPut, r.Method)
		assert.Equal(t, "/otlp/logs.pb", r.URL.Path)
		assert.Equal(t, "application/x-protobuf", r.Header.Get("Content-Type"))
		assert.Contains(t, r.Header.Get("Authorization"), "Credential=admin/")
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = io.WriteString(w, "<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>")
	}))
	t.Cleanup(store.Close)

	// A later record's invalid key rejects the event before the first upload.
	keys := map[string]any{"logs": "record.body.string_value == 'bad' ? string(1 / 0) : 'logs'"}
	sink := s3Sink(store.URL, keys)
	sink.Spec["filename_append_uuid"] = false
	p := newPipeline(t, nil, []domain.SinkSpec{sink})
	assert.Equal(t, http.StatusUnprocessableEntity,
		p.post(t, request("checkout", rec{"good", "A"}, rec{"bad", "A"}), 5*time.Second))
	assert.Zero(t, uploads.Load())

	assert.Equal(t, http.StatusServiceUnavailable, p.post(t, request("checkout", rec{"good", "A"}), 5*time.Second))
	assert.Equal(t, int32(1), uploads.Load())
}

func TestContainerS3SinkSeaweedFS(t *testing.T) {
	t.Parallel()
	endpoint, client := startSeaweedFS(t)
	sink := s3Sink(endpoint, map[string]any{
		"logs":    "'logs/' + attr(record.attributes, 'customer') + '/' + timefmt(record.time_unix_nano, '%Y/%m/%d') + '/'",
		"metrics": "'metrics/'",
		"traces":  "'traces/'",
	})
	sink.Spec["filename_append_uuid"] = true
	sink.Spec["compression"] = "gzip"
	p := newPipeline(t, nil, []domain.SinkSpec{sink})

	for _, records := range [][]rec{{{"r1", "A"}, {"r2", "B"}, {"r3", "A"}}, {{"r4", "A"}, {"r5", "A"}}} {
		logs := request("checkout", records...)
		for _, record := range logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords() {
			record.TimeUnixNano = 1743645660000000000 // 2025-04-03T02:01:00Z
		}
		require.Equal(t, http.StatusOK, p.post(t, logs, 10*time.Second))
	}

	shape := otlpgen.Shape{Records: 2, Resources: 1, Teams: 1}
	metrics, traces := otlpgen.Metrics(shape), otlpgen.Traces(shape)
	require.Equal(t, http.StatusOK, p.postTo(t, "/v1/metrics", metrics, 10*time.Second))
	require.Equal(t, http.StatusOK, p.postTo(t, "/v1/traces", traces, 10*time.Second))

	expected := map[string]int{"logs/A/2025/04/03": 2, "logs/B/2025/04/03": 1, "metrics": 1, "traces": 1}
	counts := make(map[string]int)
	var listedCustomerA [][]string
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	for item := range client.ListObjects(ctx, s3TestBucket, minio.ListObjectsOptions{Recursive: true}) {
		require.NoError(t, item.Err)
		prefix, _, _ := strings.Cut(item.Key, "/")
		separator := strings.LastIndex(item.Key, "/")
		require.NotEqual(t, -1, separator, item.Key)
		dir, name := item.Key[:separator], item.Key[separator+1:]
		counts[dir]++
		require.Contains(t, expected, dir)
		require.True(t, strings.HasSuffix(name, ".pb.gz"), item.Key)
		id, err := uuid.Parse(strings.TrimSuffix(name, ".pb.gz"))
		require.NoError(t, err, item.Key)
		require.Equal(t, byte(7), id[6]>>4, "UUID version for %s", item.Key)

		decoded := readS3Object(ctx, t, client, item.Key, domain.Signal(prefix))
		switch prefix {
		case "logs":
			got := arrived([]*domain.Event{decoded})
			switch dir {
			case "logs/A/2025/04/03":
				listedCustomerA = append(listedCustomerA, got)
			case "logs/B/2025/04/03":
				require.Equal(t, []string{"checkout/e2e/r2"}, got)
			}
		case "metrics":
			require.True(t, proto.Equal(metrics, decoded.Metrics), "stored metrics differ from the input")
		case "traces":
			require.True(t, proto.Equal(traces, decoded.Traces), "stored traces differ from the input")
		}
	}
	require.Equal(t, expected, counts)
	require.Equal(t, [][]string{
		{"checkout/e2e/r1", "checkout/e2e/r3"},
		{"checkout/e2e/r4", "checkout/e2e/r5"},
	}, listedCustomerA, "objects under the same prefix are listed in upload order")
}

func startSeaweedFS(t *testing.T) (string, *minio.Client) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	containertest.SkipWithoutRuntime(ctx, t)

	const port = "8333/tcp"
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        "chrislusf/seaweedfs:4.56",
		Cmd:          []string{"mini", "-dir=/data", "-ip.bind=0.0.0.0"},
		ExposedPorts: []string{port},
		Env: map[string]string{
			"AWS_ACCESS_KEY_ID": s3TestUser, "AWS_SECRET_ACCESS_KEY": s3TestSecret, "S3_BUCKET": s3TestBucket,
		},
		WaitingFor: wait.ForListeningPort(port),
		Started:    true,
	})
	testcontainers.CleanupContainer(t, container)
	require.NoError(t, err)
	endpoint, err := container.PortEndpoint(ctx, port, "")
	require.NoError(t, err)
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(s3TestUser, s3TestSecret, ""),
		Region: s3TestRegion, BucketLookup: minio.BucketLookupPath,
	})
	require.NoError(t, err)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		probe, stop := context.WithTimeout(ctx, time.Second)
		defer stop()
		exists, checkErr := client.BucketExists(probe, s3TestBucket)
		assert.NoError(c, checkErr)
		assert.True(c, exists, "SeaweedFS must create the test bucket")
	}, 15*time.Second, 100*time.Millisecond)
	return "http://" + endpoint, client
}

func readS3Object(
	ctx context.Context,
	t *testing.T,
	client *minio.Client,
	key string,
	signal domain.Signal,
) *domain.Event {
	t.Helper()
	info, err := client.StatObject(ctx, s3TestBucket, key, minio.StatObjectOptions{})
	require.NoError(t, err)
	assert.Equal(t, "application/x-protobuf", info.ContentType)
	assert.Equal(t, "gzip", info.Metadata.Get("Content-Encoding"))

	object, err := client.GetObject(ctx, s3TestBucket, key, minio.GetObjectOptions{})
	require.NoError(t, err)
	defer object.Close()
	reader, err := gzip.NewReader(object)
	require.NoError(t, err)
	defer reader.Close()
	data, err := io.ReadAll(reader)
	require.NoError(t, err)
	event, err := domain.UnmarshalOTLPData(signal, data)
	require.NoError(t, err)
	return event
}
