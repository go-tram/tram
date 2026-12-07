// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package compression

import (
	"io"
	"sync"

	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc/encoding"
)

//nolint:gochecknoglobals // gRPC keeps codecs in a process-wide registry; registering twice is pointless.
var registerGRPC sync.Once

// RegisterGRPC registers zstd as a gRPC compressor named "zstd", as the
// OpenTelemetry Collector does, so gRPC clients and servers of the process can
// use it next to gzip. gRPC bounds the decompressed message by its maximum
// receive size.
func RegisterGRPC() {
	registerGRPC.Do(func() { encoding.RegisterCompressor(grpcZstd{}) })
}

type grpcZstd struct{}

func (grpcZstd) Name() string { return Zstd }

func (grpcZstd) Compress(w io.Writer) (io.WriteCloser, error) {
	return zstd.NewWriter(w, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderConcurrency(1))
}

func (grpcZstd) Decompress(r io.Reader) (io.Reader, error) {
	d, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(MaxDecompressedBytes))
	if err != nil {
		return nil, err
	}
	return &closingReader{d: d}, nil
}

// closingReader releases its decoder once the message is read, since gRPC
// does not close the readers it gets.
type closingReader struct {
	d    *zstd.Decoder
	done bool
}

func (c *closingReader) Read(p []byte) (int, error) {
	if c.done {
		return 0, io.EOF
	}
	n, err := c.d.Read(p)
	if err != nil {
		c.done = true
		c.d.Close()
	}
	return n, err
}
