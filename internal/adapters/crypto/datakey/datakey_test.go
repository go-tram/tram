// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package datakey_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/crypto/datakey"
)

var errKMS = errors.New("kms down")

// fakeKMS hands out data keys whose wrapped form is a counter, and unwraps
// them again; it fails while failing is set.
type fakeKMS struct {
	mu      sync.Mutex
	keys    map[string][]byte
	created int
	unwraps atomic.Int32
	failing atomic.Bool
}

func newFakeKMS() *fakeKMS { return &fakeKMS{keys: map[string][]byte{}} }

func (k *fakeKMS) source(context.Context) ([]byte, []byte, error) {
	if k.failing.Load() {
		return nil, nil, errKMS
	}
	key, err := datakey.Generate()
	if err != nil {
		return nil, nil, err
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.created++
	wrapped := fmt.Appendf(nil, "wrapped-%d", k.created)
	k.keys[string(wrapped)] = key
	return key, wrapped, nil
}

func (k *fakeKMS) unwrap(_ context.Context, wrapped []byte) ([]byte, error) {
	k.unwraps.Add(1)
	k.mu.Lock()
	defer k.mu.Unlock()
	key, ok := k.keys[string(wrapped)]
	if !ok {
		return nil, errKMS
	}
	return key, nil
}

func (k *fakeKMS) count() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.created
}

// clock is a time that moves only when told to.
type clock struct{ nanos atomic.Int64 }

func (c *clock) now() time.Time          { return time.Unix(0, c.nanos.Load()) }
func (c *clock) advance(d time.Duration) { c.nanos.Add(int64(d)) }

func newRotator(t *testing.T, kms *fakeKMS, c *clock) *datakey.Rotator {
	t.Helper()
	r, err := datakey.NewRotatorAt(context.Background(), kms.source, slog.New(slog.DiscardHandler), c.now)
	require.NoError(t, err)
	return r
}

func encrypt(t *testing.T, r *datakey.Rotator, plaintext string) ([]byte, []byte) {
	t.Helper()
	sealed, wrapped, err := r.Encrypt([]byte(plaintext), []byte("aad"))
	require.NoError(t, err)
	return sealed, wrapped
}

func TestRotatesByAge(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	cache := datakey.NewCache(kms.unwrap)

	first, firstWrapped := encrypt(t, r, "one")
	c.advance(datakey.MaxAge - time.Second)
	_, wrapped := encrypt(t, r, "still the first key")
	r.Wait()
	assert.Equal(t, firstWrapped, wrapped)
	assert.Equal(t, 1, kms.count())

	c.advance(time.Second)
	// This call starts the rotation and still uses the old key.
	encrypt(t, r, "starts the rotation")
	r.Wait()
	second, secondWrapped := encrypt(t, r, "two")
	assert.NotEqual(t, firstWrapped, secondWrapped)
	assert.Equal(t, 2, kms.count())

	// The JWEs of both data keys open.
	for plaintext, sealed := range map[string][2][]byte{
		"one": {first, firstWrapped},
		"two": {second, secondWrapped},
	} {
		opened, err := cache.Open(context.Background(), sealed[1], sealed[0], []byte("aad"))
		require.NoError(t, err)
		assert.Equal(t, plaintext, string(opened))
	}
}

func TestRotatesByUses(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	r.SetLimits(3, datakey.HardUses)

	_, first := encrypt(t, r, "1")
	encrypt(t, r, "2")
	r.Wait()
	assert.Equal(t, 1, kms.count())
	encrypt(t, r, "3")
	r.Wait()
	_, second := encrypt(t, r, "4")
	assert.NotEqual(t, first, second)
	assert.Equal(t, 2, kms.count())
}

func TestFailedRotationKeepsTheKeyAndRetries(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	_, first := encrypt(t, r, "1")

	kms.failing.Store(true)
	c.advance(datakey.MaxAge)
	encrypt(t, r, "fails to rotate")
	r.Wait()
	_, wrapped := encrypt(t, r, "no retry yet")
	r.Wait()
	assert.Equal(t, first, wrapped, "the current key is used further")

	kms.failing.Store(false)
	encrypt(t, r, "still no retry")
	r.Wait()
	assert.Equal(t, 1, kms.count(), "no retry before the retry interval")

	c.advance(datakey.RetryInterval)
	encrypt(t, r, "retries")
	r.Wait()
	_, wrapped = encrypt(t, r, "new key")
	assert.NotEqual(t, first, wrapped)
}

func TestRefusesAnExhaustedKey(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	r.SetLimits(1, 2)
	kms.failing.Store(true)

	encrypt(t, r, "1")
	r.Wait()
	encrypt(t, r, "2")
	r.Wait()
	_, _, err := r.Encrypt([]byte("3"), nil)
	require.ErrorIs(t, err, datakey.ErrExhausted)

	kms.failing.Store(false)
	c.advance(datakey.RetryInterval)
	_, _, err = r.Encrypt([]byte("4"), nil)
	require.ErrorIs(t, err, datakey.ErrExhausted, "the rotation runs in the background")
	r.Wait()
	encrypt(t, r, "5")
}

func TestNewRotatorNeedsAKey(t *testing.T) {
	t.Parallel()
	kms := newFakeKMS()
	kms.failing.Store(true)
	_, err := datakey.NewRotator(context.Background(), kms.source, slog.New(slog.DiscardHandler))
	require.ErrorIs(t, err, errKMS)

	_, err = datakey.NewRotator(context.Background(), func(context.Context) ([]byte, []byte, error) {
		return []byte("short"), []byte("w"), nil
	}, slog.New(slog.DiscardHandler))
	require.Error(t, err)
}

func TestCacheUnwrapsOnce(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	cache := datakey.NewCache(kms.unwrap)
	sealed, wrapped := encrypt(t, r, "x")

	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			opened, err := cache.Open(context.Background(), wrapped, sealed, []byte("aad"))
			if err != nil {
				t.Error(err)
				return
			}
			assert.Equal(t, "x", string(opened))
		})
	}
	wg.Wait()
	assert.Equal(t, int32(1), kms.unwraps.Load())
}

func TestCacheRefuses(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	cache := datakey.NewCache(kms.unwrap)
	sealed, wrapped := encrypt(t, r, "x")

	_, err := cache.Open(context.Background(), wrapped, sealed, []byte("other aad"))
	require.ErrorIs(t, err, datakey.ErrDecryptionFailed)
	altered := bytes.Clone(sealed)
	altered[len(altered)-1] ^= 1
	_, err = cache.Open(context.Background(), wrapped, altered, []byte("aad"))
	require.ErrorIs(t, err, datakey.ErrDecryptionFailed)
	_, err = cache.Open(context.Background(), wrapped, sealed[:20], []byte("aad"))
	require.ErrorIs(t, err, datakey.ErrDecryptionFailed)
	_, err = cache.Open(context.Background(), []byte("unknown"), sealed, []byte("aad"))
	require.ErrorIs(t, err, errKMS)
}

func TestCacheIsBounded(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	r.SetLimits(1, datakey.HardUses)
	cache := datakey.NewCache(kms.unwrap)
	cache.SetLimit(2)

	for i := range 5 {
		sealed, wrapped := encrypt(t, r, "x")
		r.Wait()
		_, err := cache.Open(context.Background(), wrapped, sealed, []byte("aad"))
		require.NoError(t, err, i)
		assert.LessOrEqual(t, cache.Len(), 2)
	}
}

func TestConcurrentEncryptionWhileRotating(t *testing.T) {
	t.Parallel()
	kms, c := newFakeKMS(), &clock{}
	r := newRotator(t, kms, c)
	r.SetLimits(7, datakey.HardUses)
	cache := datakey.NewCache(kms.unwrap)

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				plaintext := fmt.Sprintf("%d-%d", g, i)
				sealed, wrapped, err := r.Encrypt([]byte(plaintext), nil)
				if err != nil {
					t.Error(err)
					return
				}
				opened, err := cache.Open(context.Background(), wrapped, sealed, nil)
				if err != nil {
					t.Error(err)
					return
				}
				assert.Equal(t, plaintext, string(opened))
			}
		})
	}
	wg.Wait()
	r.Wait()
	assert.Greater(t, kms.count(), 1)
}
