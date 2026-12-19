// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package compression compresses what sinks send or store, with the methods
// every sink's `compression` names: none, gzip and zstd, and decompresses
// what sources read.
//
// Broker messages and buffer entries carry no header or property naming the
// method: Decompress recognizes gzip and zstd by their magic bytes, which an
// OTLP protobuf body never starts with (its first byte is the tag of field 1,
// 0x0a). So every driver can carry them, and a reader needs no setting to read
// compressed and plain bodies alike. Over HTTP the method is the
// Content-Encoding, see NewReader; over gRPC the codec registered by package
// grpc encoding, see RegisterGRPC.
package compression

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
)

// The values of a sink's `compression`.
const (
	None = "none"
	Gzip = "gzip"
	Zstd = "zstd"
)

// MaxDecompressedBytes bounds what Decompress returns, so a small body
// cannot unpack into more memory than the process has. OTLP data of that
// size is far beyond any broker's message limit before compression.
const MaxDecompressedBytes = 256 << 20

// ErrTooLarge is returned for a body that unpacks to more than
// MaxDecompressedBytes.
var ErrTooLarge = fmt.Errorf("decompressed body larger than %d bytes", MaxDecompressedBytes)

//nolint:gochecknoglobals // Magic bytes of the formats Decompress recognizes.
var (
	gzipMagic = []byte{0x1f, 0x8b}
	zstdMagic = []byte{0x28, 0xb5, 0x2f, 0xfd}
)

// Compressor returns the function that compresses a body with the named
// method; for "none" and "" it returns the body as it is. gzip and zstd use
// their fastest level: OTLP data compresses well already there, and the CPU
// is spent on every message.
func Compressor(method string) (func([]byte) ([]byte, error), error) {
	if method == Gzip {
		return fastGzip.compress, nil
	}
	return compressor(method)
}

// StorageCompressor is Compressor, except that gzip uses its default level:
// stored objects are kept, so their size counts more than the CPU spent once.
func StorageCompressor(method string) (func([]byte) ([]byte, error), error) {
	if method == Gzip {
		return defaultGzip.compress, nil
	}
	return compressor(method)
}

func compressor(method string) (func([]byte) ([]byte, error), error) {
	switch method {
	case "", None:
		return identity, nil
	case Zstd:
		return zstdBytes, nil
	default:
		return nil, fmt.Errorf("unknown compression %q", method)
	}
}

// Known reports whether method is one of gzip and zstd.
func Known(method string) bool { return method == Gzip || method == Zstd }

// NewReader returns a reader of r decompressed with method (gzip or zstd), the
// Content-Encoding of an HTTP body. It does not bound the output; read it
// through an [io.LimitReader]. Close releases the decoder.
func NewReader(method string, r io.Reader) (io.ReadCloser, error) {
	switch method {
	case Gzip:
		reader, err := gzip.NewReader(r)
		if err != nil {
			return nil, fmt.Errorf("gzip: %w", err)
		}
		return reader, nil
	case Zstd:
		// Concurrency 1 decodes in the reading goroutine; the window is
		// bounded like Decompress's output.
		d, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(MaxDecompressedBytes))
		if err != nil {
			return nil, fmt.Errorf("zstd: %w", err)
		}
		return zstdReader{d}, nil
	default:
		return nil, fmt.Errorf("unknown compression %q", method)
	}
}

// zstdReader is a zstd.Decoder as an [io.ReadCloser].
type zstdReader struct{ *zstd.Decoder }

func (z zstdReader) Close() error {
	z.Decoder.Close()
	return nil
}

// Decompress returns body unpacked if it starts with the magic bytes of gzip
// or zstd, and body itself otherwise.
func Decompress(body []byte) ([]byte, error) {
	switch {
	case bytes.HasPrefix(body, zstdMagic):
		out, err := decoder().DecodeAll(body, nil)
		if errors.Is(err, zstd.ErrDecoderSizeExceeded) || errors.Is(err, zstd.ErrWindowSizeExceeded) {
			return nil, ErrTooLarge
		}
		if err != nil {
			return nil, fmt.Errorf("zstd: %w", err)
		}
		return out, nil
	case bytes.HasPrefix(body, gzipMagic):
		return gunzip(body)
	default:
		return body, nil
	}
}

//nolint:gochecknoglobals // The encoder and decoder are safe for concurrent use and costly to create.
var (
	encoder = sync.OnceValue(func() *zstd.Encoder {
		// Without a writer, NewWriter cannot fail for valid options.
		e, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
		return e
	})
	decoder = sync.OnceValue(func() *zstd.Decoder {
		d, _ := zstd.NewReader(nil, zstd.WithDecoderConcurrency(0), zstd.WithDecoderMaxMemory(MaxDecompressedBytes))
		return d
	})
	fastGzip    = &gzipPool{level: gzip.BestSpeed}
	defaultGzip = &gzipPool{level: gzip.DefaultCompression}
)

// expectedRatio sizes the output buffer of zstd for OTLP data, which
// compresses about this many times.
const expectedRatio = 4

func identity(data []byte) ([]byte, error) { return data, nil }

func zstdBytes(data []byte) ([]byte, error) {
	return encoder().EncodeAll(data, make([]byte, 0, len(data)/expectedRatio)), nil
}

// gzipPool pools the gzip writers of one level.
type gzipPool struct {
	level   int
	writers sync.Pool
}

func (p *gzipPool) compress(data []byte) ([]byte, error) {
	var buffer bytes.Buffer
	writer, ok := p.writers.Get().(*gzip.Writer)
	if ok {
		writer.Reset(&buffer)
	} else {
		// The levels of the pools are valid, so NewWriterLevel cannot fail.
		writer, _ = gzip.NewWriterLevel(&buffer, p.level)
	}
	_, writeErr := writer.Write(data)
	closeErr := writer.Close()
	// Detach the buffer so the pool does not retain the compressed body.
	writer.Reset(io.Discard)
	p.writers.Put(writer)
	if err := errors.Join(writeErr, closeErr); err != nil {
		return nil, err
	}
	return buffer.Bytes(), nil
}

func gunzip(body []byte) ([]byte, error) {
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("gzip: %w", err)
	}
	defer reader.Close()
	out, err := io.ReadAll(io.LimitReader(reader, MaxDecompressedBytes+1))
	if err != nil {
		return nil, fmt.Errorf("gzip: %w", err)
	}
	if len(out) > MaxDecompressedBytes {
		return nil, ErrTooLarge
	}
	return out, nil
}
