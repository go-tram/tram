// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package claimcheck_test

import (
	"crypto/rand"
	"fmt"
	"testing"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck/claimchecktest"
	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/core/domain"
)

// benchSizes are body sizes from a small batch to one above NATS' default
// max_payload.
var benchSizes = []int{64 << 10, 1 << 20, 8 << 20} //nolint:gochecknoglobals // Test table.

// The claim check's own cost on the way out: checksum, claim and the copy of
// the in-memory store; a real store adds its upload.
func BenchmarkWriterPut(b *testing.B) {
	for _, size := range benchSizes {
		body := make([]byte, size)
		_, _ = rand.Read(body)
		writer := claimcheck.NewWriter(claimchecktest.NewMemory(), compression.Zstd, 0, "/tram/sinks/test")
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := writer.Put(b.Context(), domain.SignalLogs, "bench/", body); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The claim check's own cost on the way in: parsing the claim, reading the
// object and verifying it; a real store adds its download.
func BenchmarkReaderResolve(b *testing.B) {
	for _, size := range benchSizes {
		body := make([]byte, size)
		_, _ = rand.Read(body)
		memory := claimchecktest.NewMemory()
		claim, err := claimcheck.NewWriter(memory, compression.Zstd, 0, "/tram/sinks/test").
			Put(b.Context(), domain.SignalLogs, "bench/", body)
		if err != nil {
			b.Fatal(err)
		}
		reader, err := claimcheck.NewReader(memory, 0)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			b.SetBytes(int64(size))
			b.ReportAllocs()
			for b.Loop() {
				if _, resolveErr := reader.Resolve(b.Context(), claim); resolveErr != nil {
					b.Fatal(resolveErr)
				}
			}
		})
	}
}
