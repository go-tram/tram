// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package compression_test

import (
	"bytes"
	"strings"
	"testing"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/compression"
)

// An OTLP body: field 1 (resource_logs), length-delimited, repeated
// content that compresses well.
func otlpBody() []byte {
	return append([]byte{0x0a, 0x80, 0x01}, bytes.Repeat([]byte("tenant-1234 log line "), 200)...)
}

func TestRoundTrip(t *testing.T) {
	t.Parallel()
	compressors := map[string]func(string) (func([]byte) ([]byte, error), error){
		"messages": compression.Compressor,
		"storage":  compression.StorageCompressor,
	}
	for name, compressor := range compressors {
		for _, method := range []string{compression.Gzip, compression.Zstd} {
			t.Run(name+"/"+method, func(t *testing.T) {
				t.Parallel()
				compress, err := compressor(method)
				require.NoError(t, err)
				body := otlpBody()
				packed, err := compress(body)
				require.NoError(t, err)
				assert.Less(t, len(packed), len(body)/4)

				out, err := compression.Decompress(packed)
				require.NoError(t, err)
				assert.Equal(t, body, out)
			})
		}
	}
}

// Messages are gzipped at the fastest level and stored objects at the default
// level, also with writers reused from the pool.
func TestGzipLevels(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		compressor func(string) (func([]byte) ([]byte, error), error)
		level      int
	}{
		"messages": {compression.Compressor, gzip.BestSpeed},
		"storage":  {compression.StorageCompressor, gzip.DefaultCompression},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			body := []byte(strings.Repeat("tenant-1234 log line with some varying text ", 50))
			var want bytes.Buffer
			writer, err := gzip.NewWriterLevel(&want, tc.level)
			require.NoError(t, err)
			_, err = writer.Write(body)
			require.NoError(t, err)
			require.NoError(t, writer.Close())

			compress, err := tc.compressor(compression.Gzip)
			require.NoError(t, err)
			for range 3 {
				packed, compressErr := compress(body)
				require.NoError(t, compressErr)
				assert.Equal(t, want.Bytes(), packed)
			}
		})
	}
}

func TestStorageCompressorRejectsUnknown(t *testing.T) {
	t.Parallel()
	_, err := compression.StorageCompressor("brotli")
	require.Error(t, err)
}

// A plain body is returned as it is, also an empty one.
func TestDecompressPlain(t *testing.T) {
	t.Parallel()
	for _, body := range [][]byte{otlpBody(), {}, nil, {0x1f}} {
		out, err := compression.Decompress(body)
		require.NoError(t, err)
		assert.Equal(t, body, out)
	}
}

func TestNone(t *testing.T) {
	t.Parallel()
	for _, method := range []string{"", compression.None} {
		compress, err := compression.Compressor(method)
		require.NoError(t, err)
		out, err := compress(otlpBody())
		require.NoError(t, err)
		assert.Equal(t, otlpBody(), out)
	}
	_, err := compression.Compressor("lz4")
	require.Error(t, err)
}

// A body with the magic bytes but broken data fails instead of being passed
// on as protobuf.
func TestDecompressBroken(t *testing.T) {
	t.Parallel()
	for _, body := range [][]byte{
		{0x1f, 0x8b, 0x08, 0x00, 0x01, 0x02},
		{0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x01, 0x02},
	} {
		_, err := compression.Decompress(body)
		require.Error(t, err)
	}
}

// A small body that unpacks to more than MaxDecompressedBytes is refused.
func TestDecompressBomb(t *testing.T) {
	t.Parallel()
	zeros := make([]byte, compression.MaxDecompressedBytes+1)
	for _, method := range []string{compression.Gzip, compression.Zstd} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			var packed []byte
			if method == compression.Zstd {
				// The shared encoder writes the content size into the frame;
				// a streaming encoder does not, so the decoder has to stop on
				// the output itself.
				var buf bytes.Buffer
				w, err := zstd.NewWriter(&buf, zstd.WithEncoderLevel(zstd.SpeedFastest))
				require.NoError(t, err)
				_, err = w.Write(zeros)
				require.NoError(t, err)
				require.NoError(t, w.Close())
				packed = buf.Bytes()
			} else {
				compress, err := compression.Compressor(method)
				require.NoError(t, err)
				packed, err = compress(zeros)
				require.NoError(t, err)
			}
			require.Less(t, len(packed), 2<<20)
			_, err := compression.Decompress(packed)
			require.ErrorIs(t, err, compression.ErrTooLarge)
		})
	}
}
