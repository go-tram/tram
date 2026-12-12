// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package datakey holds the data keys the crypto drivers encrypt with: a
// [Rotator] that replaces the data key of a crypter before AES-GCM with
// random nonces reaches its limit, and a [Cache] of the data keys a
// decrypter unwrapped.
//
// A data key exists only in memory and in wrapped form in every JWE it
// encrypted, so there is no state to keep: a restarted process starts with
// a new data key, and the JWEs of the old one still carry it.
package datakey

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
)

// Size is the size of a data key in bytes (AES-256).
const Size = 32

const (
	// MaxAge is the age at which a data key is replaced.
	MaxAge = time.Hour
	// MaxUses is the number of encryptions after which a data key is
	// replaced, well below [HardUses].
	MaxUses = 1 << 30
	// HardUses is the number of encryptions a data key is never used
	// beyond: NIST SP 800-38D allows 2^32 encryptions with random 96-bit
	// nonces under one key.
	HardUses = 1 << 32
	// retryInterval is the time after a failed rotation before the next
	// attempt; until then, the current data key is used further.
	retryInterval = time.Minute
	// rotateTimeout bounds one attempt to create a data key.
	rotateTimeout = 30 * time.Second
	// cacheSize is the number of unwrapped data keys a [Cache] holds.
	cacheSize = 1024
)

var (
	// ErrExhausted is a data key used [HardUses] times because no new one
	// could be created; encryption fails until one can.
	ErrExhausted = errors.New("data key exhausted and no new one could be created")
	// ErrDecryptionFailed is a ciphertext that does not open with its data
	// key, e.g. because it was altered.
	ErrDecryptionFailed = errors.New("decryption failed")
)

// Source creates a data key and returns it with its wrapped form, the
// encrypted key of the JWEs it encrypts.
type Source func(ctx context.Context) (key, wrapped []byte, err error)

// Unwrap returns the data key of a wrapped one.
type Unwrap func(ctx context.Context, wrapped []byte) ([]byte, error)

type dataKey struct {
	aead    cipher.AEAD
	wrapped []byte
	created time.Time
	uses    atomic.Uint64
}

// Rotator encrypts with a data key and replaces it in the background once
// it is [MaxAge] old or was used [MaxUses] times. It is safe for concurrent
// use.
type Rotator struct {
	source Source
	logger *slog.Logger

	now      func() time.Time
	maxAge   time.Duration
	maxUses  uint64
	hardUses uint64

	current     atomic.Pointer[dataKey]
	rotating    atomic.Bool
	nextAttempt atomic.Int64
	wg          sync.WaitGroup
}

// NewRotator creates the first data key with source and returns the
// rotator; it fails if the first data key cannot be created.
func NewRotator(ctx context.Context, source Source, logger *slog.Logger) (*Rotator, error) {
	return newRotatorAt(ctx, source, logger, time.Now)
}

func newRotatorAt(ctx context.Context, source Source, logger *slog.Logger, now func() time.Time) (*Rotator, error) {
	r := &Rotator{
		source:   source,
		logger:   logger,
		now:      now,
		maxAge:   MaxAge,
		maxUses:  MaxUses,
		hardUses: HardUses,
	}
	if err := r.rotate(ctx); err != nil {
		return nil, err
	}
	return r, nil
}

// Encrypt returns the nonce, ciphertext and tag of plaintext under the
// current data key, and that key's wrapped form.
func (r *Rotator) Encrypt(plaintext, aad []byte) ([]byte, []byte, error) {
	key := r.current.Load()
	uses := key.uses.Add(1)
	if uses > r.hardUses {
		r.rotateInBackground()
		return nil, nil, ErrExhausted
	}
	if uses >= r.maxUses || r.now().Sub(key.created) >= r.maxAge {
		r.rotateInBackground()
	}
	nonce := make([]byte, key.aead.NonceSize(), key.aead.NonceSize()+len(plaintext)+key.aead.Overhead())
	if _, err := rand.Read(nonce); err != nil {
		return nil, nil, fmt.Errorf("read nonce: %w", err)
	}
	return key.aead.Seal(nonce, nonce, plaintext, aad), key.wrapped, nil
}

// rotateInBackground starts one rotation unless one is running or the last
// one failed less than [retryInterval] ago.
func (r *Rotator) rotateInBackground() {
	if r.now().UnixNano() < r.nextAttempt.Load() || !r.rotating.CompareAndSwap(false, true) {
		return
	}
	r.wg.Go(func() {
		defer r.rotating.Store(false)
		ctx, cancel := context.WithTimeout(context.Background(), rotateTimeout)
		defer cancel()
		if err := r.rotate(ctx); err != nil {
			r.nextAttempt.Store(r.now().Add(retryInterval).UnixNano())
			r.logger.Warn("rotating the data key failed; the current one is used further",
				slog.Any("error", err), slog.Duration("retry_in", retryInterval))
		}
	})
}

// rotate creates a data key and makes it the current one.
func (r *Rotator) rotate(ctx context.Context) error {
	key, wrapped, err := r.source(ctx)
	if err != nil {
		return err
	}
	aead, err := NewAEAD(key)
	if err != nil {
		return err
	}
	r.current.Store(&dataKey{aead: aead, wrapped: wrapped, created: r.now()})
	return nil
}

// Wait waits for a rotation in the background to finish.
func (r *Rotator) Wait() { r.wg.Wait() }

// NewAEAD returns AES-256-GCM with key.
func NewAEAD(key []byte) (cipher.AEAD, error) {
	if len(key) != Size {
		return nil, fmt.Errorf("data key of %d bytes, want %d", len(key), Size)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	return cipher.NewGCM(block)
}

// Generate returns a random data key.
func Generate() ([]byte, error) {
	key := make([]byte, Size)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate data key: %w", err)
	}
	return key, nil
}

// Cache opens ciphertexts with the data keys of their wrapped keys, which
// it unwraps once and keeps; it holds the keys of the last rotations of
// many crypters. It is safe for concurrent use.
type Cache struct {
	unwrap Unwrap
	limit  int

	mu      sync.RWMutex
	entries map[string]cipher.AEAD
	group   singleflight.Group
}

// NewCache returns a cache that unwraps data keys with unwrap.
func NewCache(unwrap Unwrap) *Cache {
	return &Cache{unwrap: unwrap, limit: cacheSize, entries: map[string]cipher.AEAD{}}
}

// Open returns the plaintext of sealed (nonce, ciphertext and tag) under the
// data key of wrapped.
func (c *Cache) Open(ctx context.Context, wrapped, sealed, aad []byte) ([]byte, error) {
	aead, err := c.aead(ctx, wrapped)
	if err != nil {
		return nil, err
	}
	nonceSize := aead.NonceSize()
	if len(sealed) < nonceSize+aead.Overhead() {
		return nil, fmt.Errorf("%w: ciphertext shorter than nonce and tag", ErrDecryptionFailed)
	}
	plaintext, err := aead.Open(nil, sealed[:nonceSize], sealed[nonceSize:], aad)
	if err != nil {
		return nil, fmt.Errorf("%w: wrong key or altered ciphertext", ErrDecryptionFailed)
	}
	return plaintext, nil
}

func (c *Cache) aead(ctx context.Context, wrapped []byte) (cipher.AEAD, error) {
	id := string(wrapped)
	c.mu.RLock()
	aead, ok := c.entries[id]
	c.mu.RUnlock()
	if ok {
		return aead, nil
	}
	// Records of one data key arrive together; unwrap it once.
	v, err, _ := c.group.Do(id, func() (any, error) {
		// A call that finished since the lookup above may have added it.
		c.mu.RLock()
		cached, found := c.entries[id]
		c.mu.RUnlock()
		if found {
			return cached, nil
		}
		key, err := c.unwrap(ctx, wrapped)
		if err != nil {
			return nil, err
		}
		created, err := NewAEAD(key)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		if len(c.entries) >= c.limit {
			clear(c.entries)
		}
		c.entries[id] = created
		c.mu.Unlock()
		return created, nil
	})
	if err != nil {
		return nil, err
	}
	aead, ok = v.(cipher.AEAD)
	if !ok {
		return nil, fmt.Errorf("%w: no data key", ErrDecryptionFailed)
	}
	return aead, nil
}
