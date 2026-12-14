// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package claimcheck

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"time"
	"uuid"

	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	contentType  = "application/x-protobuf"
	hexSHA256Len = 2 * sha256.Size
	// sampleName stands for the generated part of a key when a prefix is
	// checked; it has the length and characters of a real one.
	sampleName = "00000000-0000-7000-8000-000000000000"
)

// Writer uploads message bodies of the broker sink.
type Writer struct {
	store    objectstorage.Store
	timeout  time.Duration
	source   string
	suffix   string
	encoding string
}

// NewWriter returns a writer for bodies compressed with method, see package
// compression, whose claims name source as their CloudEvents source. A
// timeout of 0 lets an upload take as long as its context.
func NewWriter(store objectstorage.Store, method string, timeout time.Duration, source string) *Writer {
	w := &Writer{store: store, timeout: timeout, source: source, suffix: ".otlp.pb"}
	switch method {
	case compression.Gzip:
		w.suffix += ".gz"
		w.encoding = compression.Gzip
	case compression.Zstd:
		w.suffix += ".zst"
		w.encoding = compression.Zstd
	}
	return w
}

// CheckPrefix returns an error if no object could be stored under prefix.
func (w *Writer) CheckPrefix(prefix string) error {
	return w.store.CheckKey(w.name(prefix, sampleName))
}

// Put stores body, OTLP data of signal, in a new object under prefix and
// returns the claim to publish instead. Errors are those of
// objectstorage.Store's Put.
func (w *Writer) Put(ctx context.Context, signal domain.Signal, prefix string, body []byte) ([]byte, error) {
	if w.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, w.timeout)
		defer cancel()
	}
	id := uuid.NewV7().String()
	key := w.name(prefix, id)
	err := w.store.Put(ctx, objectstorage.Object{
		Key: key, Body: body, ContentType: contentType, ContentEncoding: w.encoding,
	})
	if err != nil {
		return nil, fmt.Errorf("claim check: %w", err)
	}
	sum := sha256.Sum256(body)
	return Marshal(Claim{
		ID: id, Source: w.source, Type: Type(signal), Time: time.Now(),
		Location: w.store.Location(), Key: key, Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:]),
	}), nil
}

// Close releases the store's connections.
func (w *Writer) Close() error {
	return w.store.Close()
}

func (w *Writer) name(prefix, id string) string {
	return prefix + id + w.suffix
}
