// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package claimcheck

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

// MaxObjectBytes bounds the objects a reader fetches: a claim is untrusted
// input, and its size decides the memory a fetch takes. It equals the most
// the source unpacks from one body.
const MaxObjectBytes = compression.MaxDecompressedBytes

// maxPrealloc bounds the buffer a fetch allocates before the object arrives.
const maxPrealloc = 16 << 20

// Reader fetches the objects that the claims in message bodies stand for.
type Reader struct {
	store   objectstorage.Reader
	timeout time.Duration
}

// NewReader returns a reader over store, which must be able to read objects
// back. A timeout of 0 lets a fetch take as long as its context.
func NewReader(store objectstorage.Store, timeout time.Duration) (*Reader, error) {
	reader, ok := store.(objectstorage.Reader)
	if !ok {
		return nil, errors.New("the claim check's object storage driver cannot read objects")
	}
	return &Reader{store: reader, timeout: timeout}, nil
}

// Resolve returns the body a message stands for: the claimed object for a
// claim, and body itself otherwise. An error wrapping domain.ErrEventRejected
// fails again on every try: the claim is invalid, or its object is missing or
// corrupt. Any other error is temporary.
func (r *Reader) Resolve(ctx context.Context, body []byte) ([]byte, error) {
	claim, ok, err := Unmarshal(body)
	if !ok {
		return body, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
	}
	if location := r.store.Location(); claim.Location != location {
		return nil, fmt.Errorf("%w: %w: the object is in %s, the claim check reads from %s",
			domain.ErrEventRejected, ErrInvalid, claim.Location, location)
	}
	if claim.Size > MaxObjectBytes {
		return nil, fmt.Errorf("%w: %w: %d bytes, limit %d",
			domain.ErrEventRejected, ErrInvalid, claim.Size, MaxObjectBytes)
	}
	data, err := r.fetch(ctx, claim)
	if err != nil {
		return nil, fmt.Errorf("claim check %s: %w", claim.Key, err)
	}
	return data, nil
}

func (r *Reader) fetch(ctx context.Context, claim Claim) ([]byte, error) {
	if r.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.timeout)
		defer cancel()
	}
	object, err := r.store.Get(ctx, claim.Key)
	if errors.Is(err, objectstorage.ErrNotFound) {
		return nil, fmt.Errorf("%w: %w: %w", domain.ErrEventRejected, ErrMissing, err)
	}
	if err != nil {
		return nil, err
	}
	defer object.Close()

	// The claim sizes the buffer, up to a bound, since the size is untrusted
	// until the object confirms it. One byte more than claimed tells a longer
	// object apart.
	var buf bytes.Buffer
	buf.Grow(int(min(claim.Size, maxPrealloc)) + bytes.MinRead)
	if _, err = buf.ReadFrom(io.LimitReader(object, claim.Size+1)); err != nil {
		return nil, fmt.Errorf("read object: %w", err)
	}
	data := buf.Bytes()
	if int64(len(data)) != claim.Size {
		return nil, fmt.Errorf("%w: %w: size differs from the claim's %d bytes",
			domain.ErrEventRejected, ErrCorrupt, claim.Size)
	}
	sum := sha256.Sum256(data)
	if hex.EncodeToString(sum[:]) != claim.SHA256 {
		return nil, fmt.Errorf("%w: %w: checksum differs from the claim's",
			domain.ErrEventRejected, ErrCorrupt)
	}
	return data, nil
}
