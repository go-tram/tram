// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package claimcheck_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck/claimchecktest"
	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

func otlpBody(t *testing.T) []byte {
	t.Helper()
	event := &domain.Event{Logs: otlpgen.Logs(otlpgen.Shapes()[0])}
	_, data, err := event.MarshalOTLPData()
	require.NoError(t, err)
	return data
}

func newClaim(key string, size int64, sum string) claimcheck.Claim {
	return claimcheck.Claim{
		ID: "0199a000-0000-7000-8000-000000000000", Source: "/tram/sinks/test",
		Type: claimcheck.Type(domain.SignalLogs), Location: claimchecktest.Location,
		Key: key, Size: size, SHA256: sum,
	}
}

func validClaim() claimcheck.Claim {
	return newClaim("tenant-a/x.otlp.pb", 3, strings.Repeat("ab", sha256.Size))
}

func TestMarshalRoundTrip(t *testing.T) {
	t.Parallel()

	claim := validClaim()
	claim.Time = time.Date(2026, 12, 14, 10, 0, 0, 123456789, time.UTC)
	for _, key := range []string{
		"tenant-a/x.otlp.pb",
		"resource=postgres_0322ac8e/20261214T100000.123456Z_x.otlp.pb.zst",
		"/leading/slash",
		"colon:in/first segment?with#query%and space/ü",
		"double//slash",
	} {
		claim.Key = key
		got, ok, err := claimcheck.Unmarshal(claimcheck.Marshal(claim))
		require.NoError(t, err, key)
		require.True(t, ok, key)
		assert.Equal(t, claim, got, key)
	}
}

// A claim is a CloudEvent in the JSON format whose dataref is the object's
// URI.
func TestMarshalIsCloudEvent(t *testing.T) {
	t.Parallel()

	claim := validClaim()
	claim.Location = "s3://tram-claims/"
	claim.Key = "resource=postgres_1/a b:c.otlp.pb"
	claim.Time = time.Date(2026, 12, 14, 10, 0, 0, 0, time.FixedZone("CET", 3600))
	var got map[string]any
	require.NoError(t, json.Unmarshal(claimcheck.Marshal(claim), &got))
	assert.Equal(t, map[string]any{
		"specversion":     "1.0",
		"id":              claim.ID,
		"source":          "/tram/sinks/test",
		"type":            "io.github.go-tram.otlp.logs",
		"time":            "2026-12-14T09:00:00Z",
		"datacontenttype": "application/x-protobuf",
		"dataref":         "s3://tram-claims/resource=postgres_1/a%20b%3Ac.otlp.pb",
		"datasize":        float64(3),
		"datasha256":      claim.SHA256,
	}, got)
}

// Other producers can send claims: the optional attributes may be missing,
// unknown ones and null values are ignored.
func TestUnmarshalAcceptsMinimalCloudEvent(t *testing.T) {
	t.Parallel()

	sum := strings.Repeat("ab", sha256.Size)
	body := `{"specversion":"1.0","id":"1","source":"https://example.com/producer","type":"com.example.otlp",` +
		`"dataref":"s3://bucket/tenant-a/x.otlp.pb","datasize":3,"datasha256":"` + sum + `",` +
		`"time":null,"datacontenttype":"application/x-protobuf; proto=x","subject":"s","comexample":5}`
	got, ok, err := claimcheck.Unmarshal([]byte(body))
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, claimcheck.Claim{
		ID: "1", Source: "https://example.com/producer", Type: "com.example.otlp",
		Location: "s3://bucket/", Key: "tenant-a/x.otlp.pb", Size: 3, SHA256: sum,
	}, got)
}

// Bodies a broker sink publishes without claim check are no claims, whatever
// their compression.
func TestUnmarshalPassesInlineBodies(t *testing.T) {
	t.Parallel()

	body := otlpBody(t)
	bodies := map[string][]byte{"empty": nil, "protobuf": body}
	for _, method := range []string{compression.Gzip, compression.Zstd} {
		compress, err := compression.Compressor(method)
		require.NoError(t, err)
		bodies[method], err = compress(body)
		require.NoError(t, err)
	}
	for name, body := range bodies {
		_, ok, err := claimcheck.Unmarshal(body)
		require.NoError(t, err, name)
		assert.False(t, ok, name)
	}
}

func TestUnmarshalRejectsInvalidClaims(t *testing.T) {
	t.Parallel()

	valid := map[string]any{
		"specversion": "1.0", "id": "1", "source": "/s", "type": "t",
		"dataref": "s3://b/k", "datasize": 3, "datasha256": strings.Repeat("ab", sha256.Size),
	}
	with := func(key string, value any) string {
		e := maps.Clone(valid)
		if value == nil {
			delete(e, key)
		} else {
			e[key] = value
		}
		body, err := json.Marshal(e)
		require.NoError(t, err)
		return string(body)
	}
	for name, body := range map[string]string{
		"broken JSON":           `{"specversion":`,
		"old format":            `{"tram.claim":{"key":"k","size":3,"sha256":"` + strings.Repeat("ab", sha256.Size) + `"}}`,
		"other specversion":     with("specversion", "0.3"),
		"no id":                 with("id", nil),
		"no source":             with("source", nil),
		"no type":               with("type", nil),
		"no dataref":            with("dataref", nil),
		"relative dataref":      with("dataref", "k"),
		"network path dataref":  with("dataref", "//host/k"),
		"dataref without key":   with("dataref", "s3://b/"),
		"dataref with user":     with("dataref", "s3://u@b/k"),
		"dataref with port":     with("dataref", "s3://b:9000/k"),
		"dataref with query":    with("dataref", "s3://b/k?x=1"),
		"dataref with fragment": with("dataref", "s3://b/k#x"),
		"zero size":             with("datasize", 0),
		"size as string":        with("datasize", "3"),
		"short sum":             with("datasha256", "ab"),
		"other content type":    with("datacontenttype", "application/json"),
		"broken time":           with("time", "yesterday"),
	} {
		_, ok, err := claimcheck.Unmarshal([]byte(body))
		assert.True(t, ok, name)
		require.ErrorIs(t, err, claimcheck.ErrInvalid, name)
	}
}

func TestSplit(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	drivers := driver.Set[objectstorage.Driver]{claimchecktest.Name: memory}

	spec := map[string]any{"driver": "nats"}
	got, store, err := claimcheck.Split(spec, drivers)
	require.NoError(t, err)
	assert.Nil(t, store)
	assert.Equal(t, spec, got)

	spec = map[string]any{"driver": "nats", claimcheck.Field: map[string]any{
		"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{"bucket": "b"}, "timeout": "1s",
	}}
	got, store, err = claimcheck.Split(spec, drivers)
	require.NoError(t, err)
	require.NotNil(t, store)
	assert.Same(t, memory, store.Driver)
	assert.Equal(t, map[string]any{"bucket": "b"}, store.Opts)
	assert.Equal(t, map[string]any{"driver": claimchecktest.Name, "timeout": "1s"}, got[claimcheck.Field])
	// The caller's spec stays as it was.
	assert.Contains(t, spec[claimcheck.Field], claimchecktest.Name)

	for name, settings := range map[string]any{
		"no object":      "s3",
		"no driver":      map[string]any{},
		"unknown driver": map[string]any{"driver": "gcs", "gcs": map[string]any{}},
		"no options":     map[string]any{"driver": claimchecktest.Name},
	} {
		_, _, err = claimcheck.Split(map[string]any{claimcheck.Field: settings}, drivers)
		require.Error(t, err, name)
	}
}

func TestParseTimeout(t *testing.T) {
	t.Parallel()

	for raw, want := range map[string]time.Duration{"": 0, "0s": 0, "1500ms": 1500 * time.Millisecond} {
		got, err := claimcheck.ParseTimeout(raw)
		require.NoError(t, err, raw)
		assert.Equal(t, want, got, raw)
	}
	for _, raw := range []string{"soon", "-1s"} {
		_, err := claimcheck.ParseTimeout(raw)
		require.Error(t, err, raw)
	}
}

// Put stores the body as it is under the prefix, names and labels the object
// by the compression, and the claim it returns describes it.
func TestWriterPut(t *testing.T) {
	t.Parallel()

	for method, want := range map[string]struct{ suffix, encoding string }{
		compression.None: {suffix: ".otlp.pb"},
		compression.Gzip: {suffix: ".otlp.pb.gz", encoding: compression.Gzip},
		compression.Zstd: {suffix: ".otlp.pb.zst", encoding: compression.Zstd},
	} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			memory := claimchecktest.NewMemory()
			writer := claimcheck.NewWriter(memory, method, time.Second, "/tram/sinks/test")

			body := []byte("compressed otlp")
			claimBody, err := writer.Put(t.Context(), domain.SignalLogs, "tenant-a/", body)
			require.NoError(t, err)
			claim, ok, err := claimcheck.Unmarshal(claimBody)
			require.NoError(t, err)
			require.True(t, ok)

			assert.Equal(t, "tenant-a/"+claim.ID+want.suffix, claim.Key)
			assert.Equal(t, "/tram/sinks/test", claim.Source)
			assert.Equal(t, claimchecktest.Location, claim.Location)
			assert.Equal(t, "io.github.go-tram.otlp.logs", claim.Type)
			assert.WithinDuration(t, time.Now(), claim.Time, time.Minute)
			assert.Equal(t, int64(len(body)), claim.Size)
			sum := sha256.Sum256(body)
			assert.Equal(t, hex.EncodeToString(sum[:]), claim.SHA256)

			object, ok := memory.Object(claim.Key)
			require.True(t, ok)
			assert.Equal(t, body, object.Body)
			assert.Equal(t, "application/x-protobuf", object.ContentType)
			assert.Equal(t, want.encoding, object.ContentEncoding)
		})
	}
}

func TestWriterKeysAreUnique(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	writer := claimcheck.NewWriter(memory, compression.None, 0, "/tram/sinks/test")
	for range 3 {
		_, err := writer.Put(t.Context(), domain.SignalLogs, "p/", []byte("x"))
		require.NoError(t, err)
	}
	assert.Len(t, memory.Keys(), 3)
}

func TestWriterChecksPrefix(t *testing.T) {
	t.Parallel()

	writer := claimcheck.NewWriter(claimchecktest.NewMemory(), compression.None, 0, "/tram/sinks/test")
	require.NoError(t, writer.CheckPrefix("tenant-a/"))
	require.Error(t, writer.CheckPrefix("bad/"))
}

func TestWriterPutFails(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	memory.Fail(true)
	_, err := claimcheck.NewWriter(memory, compression.None, 0, "/tram/sinks/test").
		Put(t.Context(), domain.SignalLogs, "p/", []byte("x"))
	require.ErrorIs(t, err, claimchecktest.ErrFailing)
}

func newReader(t *testing.T, memory *claimchecktest.Memory) *claimcheck.Reader {
	t.Helper()
	reader, err := claimcheck.NewReader(memory, time.Second)
	require.NoError(t, err)
	return reader
}

func TestReaderResolves(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	body := otlpBody(t)
	claim, err := claimcheck.NewWriter(memory, compression.None, 0, "/tram/sinks/test").
		Put(t.Context(), domain.SignalLogs, "p/", body)
	require.NoError(t, err)

	reader := newReader(t, memory)
	got, err := reader.Resolve(t.Context(), claim)
	require.NoError(t, err)
	assert.Equal(t, body, got)

	// A body without a claim stays as it is.
	got, err = reader.Resolve(t.Context(), body)
	require.NoError(t, err)
	assert.Equal(t, body, got)
}

// Claims that fail the same way on every try are rejected; a store that
// cannot be reached right now is not.
func TestReaderFailures(t *testing.T) {
	t.Parallel()

	body := []byte("compressed otlp")
	sum := sha256.Sum256(body)
	tests := []struct {
		name     string
		claim    claimcheck.Claim
		stored   []byte
		failing  bool
		want     error
		rejected bool
	}{
		{name: "missing", claim: newClaim("gone", 15, hex.EncodeToString(sum[:])),
			want: claimcheck.ErrMissing, rejected: true},
		{name: "shorter", claim: newClaim("k", 16, hex.EncodeToString(sum[:])),
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{name: "longer", claim: newClaim("k", 14, hex.EncodeToString(sum[:])),
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{name: "checksum", claim: newClaim("k", 15, strings.Repeat("00", sha256.Size)),
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{
			name:     "too large",
			claim:    newClaim("k", claimcheck.MaxObjectBytes+1, hex.EncodeToString(sum[:])),
			stored:   body,
			want:     claimcheck.ErrInvalid,
			rejected: true,
		},
		{name: "store down", claim: newClaim("k", 15, hex.EncodeToString(sum[:])),
			stored: body, failing: true, want: claimchecktest.ErrFailing},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			memory := claimchecktest.NewMemory()
			if tt.stored != nil {
				memory.Set(tt.claim.Key, tt.stored)
			}
			memory.Fail(tt.failing)

			_, err := newReader(t, memory).Resolve(t.Context(), claimcheck.Marshal(tt.claim))
			require.ErrorIs(t, err, tt.want)
			assert.Equal(t, tt.rejected, errors.Is(err, domain.ErrEventRejected))
		})
	}

	_, err := newReader(t, claimchecktest.NewMemory()).Resolve(t.Context(), []byte(`{"specversion":`))
	require.ErrorIs(t, err, claimcheck.ErrInvalid)
	require.ErrorIs(t, err, domain.ErrEventRejected)
}

// A claim of an object in another bucket is rejected unread: the source
// reads only from its own store.
func TestReaderRejectsOtherLocation(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	body := []byte("compressed otlp")
	sum := sha256.Sum256(body)
	memory.Set("k", body)
	claim := newClaim("k", int64(len(body)), hex.EncodeToString(sum[:]))
	claim.Location = "s3://other-bucket/"

	_, err := newReader(t, memory).Resolve(t.Context(), claimcheck.Marshal(claim))
	require.ErrorIs(t, err, claimcheck.ErrInvalid)
	require.ErrorIs(t, err, domain.ErrEventRejected)
	assert.Contains(t, err.Error(), "s3://other-bucket/")
}

type writeOnly struct{ objectstorage.Store }

func TestNewReaderNeedsReadableStore(t *testing.T) {
	t.Parallel()

	_, err := claimcheck.NewReader(writeOnly{claimchecktest.NewMemory()}, 0)
	require.Error(t, err)
}

// The timeout bounds a fetch.
func TestReaderTimeout(t *testing.T) {
	t.Parallel()

	reader, err := claimcheck.NewReader(blockingStore{claimchecktest.NewMemory()}, 10*time.Millisecond)
	require.NoError(t, err)
	_, err = reader.Resolve(t.Context(), claimcheck.Marshal(validClaim()))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.NotErrorIs(t, err, domain.ErrEventRejected)
}

type blockingStore struct{ *claimchecktest.Memory }

func (blockingStore) Get(ctx context.Context, _ string) (io.ReadCloser, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}
