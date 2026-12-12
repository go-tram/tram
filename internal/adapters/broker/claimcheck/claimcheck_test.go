// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package claimcheck_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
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

func validClaim() claimcheck.Claim {
	return claimcheck.Claim{Key: "tenant-a/x.otlp.pb", Size: 3, SHA256: strings.Repeat("ab", sha256.Size)}
}

func TestMarshalRoundTrip(t *testing.T) {
	t.Parallel()

	claim := validClaim()
	body := claimcheck.Marshal(claim)
	assert.True(t, strings.HasPrefix(string(body), `{"tram.claim":{`), string(body))

	got, ok, err := claimcheck.Unmarshal(body)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, claim, got)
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

	sum := strings.Repeat("ab", sha256.Size)
	for name, body := range map[string]string{
		"broken JSON": `{"tram.claim":{`,
		"null":        `{"tram.claim":null}`,
		"no key":      `{"tram.claim":{"size":3,"sha256":"` + sum + `"}}`,
		"zero size":   `{"tram.claim":{"key":"k","size":0,"sha256":"` + sum + `"}}`,
		"short sum":   `{"tram.claim":{"key":"k","size":3,"sha256":"ab"}}`,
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
			writer := claimcheck.NewWriter(memory, method, time.Second)

			body := []byte("compressed otlp")
			claimBody, err := writer.Put(t.Context(), "tenant-a/", body)
			require.NoError(t, err)
			claim, ok, err := claimcheck.Unmarshal(claimBody)
			require.NoError(t, err)
			require.True(t, ok)

			assert.True(t, strings.HasPrefix(claim.Key, "tenant-a/"), claim.Key)
			assert.True(t, strings.HasSuffix(claim.Key, want.suffix), claim.Key)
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
	writer := claimcheck.NewWriter(memory, compression.None, 0)
	for range 3 {
		_, err := writer.Put(t.Context(), "p/", []byte("x"))
		require.NoError(t, err)
	}
	assert.Len(t, memory.Keys(), 3)
}

func TestWriterChecksPrefix(t *testing.T) {
	t.Parallel()

	writer := claimcheck.NewWriter(claimchecktest.NewMemory(), compression.None, 0)
	require.NoError(t, writer.CheckPrefix("tenant-a/"))
	require.Error(t, writer.CheckPrefix("bad/"))
}

func TestWriterPutFails(t *testing.T) {
	t.Parallel()

	memory := claimchecktest.NewMemory()
	memory.Fail(true)
	_, err := claimcheck.NewWriter(memory, compression.None, 0).Put(t.Context(), "p/", []byte("x"))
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
	claim, err := claimcheck.NewWriter(memory, compression.None, 0).Put(t.Context(), "p/", body)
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
		{name: "missing", claim: claimcheck.Claim{Key: "gone", Size: 15, SHA256: hex.EncodeToString(sum[:])},
			want: claimcheck.ErrMissing, rejected: true},
		{name: "shorter", claim: claimcheck.Claim{Key: "k", Size: 16, SHA256: hex.EncodeToString(sum[:])},
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{name: "longer", claim: claimcheck.Claim{Key: "k", Size: 14, SHA256: hex.EncodeToString(sum[:])},
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{name: "checksum", claim: claimcheck.Claim{Key: "k", Size: 15, SHA256: strings.Repeat("00", sha256.Size)},
			stored: body, want: claimcheck.ErrCorrupt, rejected: true},
		{name: "too large", claim: claimcheck.Claim{
			Key: "k", Size: claimcheck.MaxObjectBytes + 1, SHA256: hex.EncodeToString(sum[:]),
		}, stored: body, want: claimcheck.ErrInvalid, rejected: true},
		{name: "store down", claim: claimcheck.Claim{Key: "k", Size: 15, SHA256: hex.EncodeToString(sum[:])},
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

	_, err := newReader(t, claimchecktest.NewMemory()).Resolve(t.Context(), []byte(`{"tram.claim":{`))
	require.ErrorIs(t, err, claimcheck.ErrInvalid)
	require.ErrorIs(t, err, domain.ErrEventRejected)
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
