// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package e2e_test

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/objectstorage/s3"
	"github.com/go-tram/tram/internal/core/domain"
)

func s3Options(endpoint string) map[string]any {
	return map[string]any{
		"endpoint": endpoint, "bucket": s3TestBucket, "region": s3TestRegion, "force_path_style": true,
		"credentials": map[string]any{"access_key_id": s3TestUser, "secret_access_key": s3TestSecret},
	}
}

// The broker sink stores each customer's records as an object in SeaweedFS
// and publishes claims to NATS; the broker source fetches the objects and
// passes on what was sent.
func TestContainerBrokerClaimCheck(t *testing.T) {
	t.Parallel()

	n := startNATS(t)
	endpoint, client := startSeaweedFS(t)
	mid := n.brokerStream(t, "claims")

	ingest := newPipeline(t, nil, []domain.SinkSpec{{
		Name: "out", Type: "broker", From: "in", Spec: n.brokerSinkSpec(
			map[string]any{"logs": fmt.Sprintf("'%s.logs'", mid)},
			"compression", "zstd",
			claimcheck.Field, map[string]any{
				"driver": "s3", "s3": s3Options(endpoint),
				"key": map[string]any{"logs": "'claims/' + attr(record.attributes, 'customer') + '/'"},
			},
		),
	}})
	in := n.brokerSource(mid, "logs", mid+".logs")
	in.Spec[claimcheck.Field] = map[string]any{"driver": "s3", "s3": s3Options(endpoint)}
	forward := newLine(t, in, nil, []domain.SinkSpec{captureSinkSpec("received", "in")})
	received := forward.sinks.sink(t, "received")

	require.Equal(t, http.StatusOK,
		ingest.post(t, request("checkout", rec{"r1", "A"}, rec{"r2", "B"}, rec{"r3", "A"}), 10*time.Second))

	// NATS holds only the claims, one per customer.
	messages := n.read(t, mid)
	require.Len(t, messages, 2)
	var keys []string
	for _, m := range messages {
		claim, ok, err := claimcheck.Unmarshal(m.Data)
		require.NoError(t, err)
		require.True(t, ok, "message holds a claim: %q", m.Data)
		keys = append(keys, claim.Key)
	}
	sort.Strings(keys)
	assert.True(t, strings.HasPrefix(keys[0], "claims/A/"), keys[0])
	assert.True(t, strings.HasPrefix(keys[1], "claims/B/"), keys[1])

	// The objects are in the bucket, labelled as compressed OTLP protobuf.
	for _, key := range keys {
		assert.True(t, strings.HasSuffix(key, ".otlp.pb.zst"), key)
		info, err := client.StatObject(t.Context(), s3TestBucket, key, minio.StatObjectOptions{})
		require.NoError(t, err)
		assert.Equal(t, "application/x-protobuf", info.ContentType)
		assert.Equal(t, "zstd", info.Metadata.Get("Content-Encoding"))
	}

	require.Eventually(t, func() bool { return len(received.received()) == 2 }, 15*time.Second, 10*time.Millisecond)
	got := arrived(received.received())
	sort.Strings(got)
	assert.Equal(t, []string{"checkout/e2e/r1", "checkout/e2e/r2", "checkout/e2e/r3"}, got)
}

// The s3 driver tells a missing object from other errors, against a real
// store, so the source rejects claims whose object is gone.
func TestContainerS3GetSeaweedFS(t *testing.T) {
	t.Parallel()

	endpoint, _ := startSeaweedFS(t)
	store, err := s3.New(validator.New(validator.WithRequiredStructEnabled())).NewStore(s3Options(endpoint))
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	reader, ok := store.(objectstorage.Reader)
	require.True(t, ok)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.NoError(t, store.Put(ctx, objectstorage.Object{Key: "get/present", Body: []byte("data")}))
	object, err := reader.Get(ctx, "get/present")
	require.NoError(t, err)
	body := make([]byte, 8)
	read, _ := object.Read(body)
	require.NoError(t, object.Close())
	assert.Equal(t, "data", string(body[:read]))

	_, err = reader.Get(ctx, "get/absent")
	require.ErrorIs(t, err, objectstorage.ErrNotFound)
}
