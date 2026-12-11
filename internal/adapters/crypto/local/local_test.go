// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package local_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/crypto/local"
	"github.com/go-tram/tram/internal/ports"
)

func testKey(t *testing.T) string {
	t.Helper()
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	return base64.StdEncoding.EncodeToString(key)
}

func newCrypter(t *testing.T, opts map[string]any) ports.Crypter {
	t.Helper()
	c, err := local.New().NewCrypter(opts, validator.New(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return c
}

func TestEncryptRoundtrip(t *testing.T) {
	t.Parallel()
	encoded := testKey(t)
	opts := map[string]any{"key": encoded}
	c := newCrypter(t, opts)
	d, err := local.New().NewDecrypter(opts, validator.New())
	require.NoError(t, err)
	assert.Equal(t, "A256KW", c.KeyAlgorithm())
	assert.Equal(t, c.KeyAlgorithm(), d.KeyAlgorithm())
	assert.Contains(t, c.KeyID(), "local:sha256:")
	assert.Equal(t, c.KeyID(), d.KeyID())

	plaintext := []byte("hello tram")
	ciphertext, wrapped, err := c.Encrypt(plaintext, nil)
	require.NoError(t, err)
	assert.NotContains(t, string(ciphertext), string(plaintext))
	assert.Len(t, wrapped, 40, "a wrapped 32-byte data key")

	opened, err := d.Decrypt(context.Background(), wrapped, ciphertext, nil)
	require.NoError(t, err)
	assert.Equal(t, plaintext, opened)
}

func TestDecryptNeedsTheSameAAD(t *testing.T) {
	t.Parallel()
	encoded := testKey(t)
	opts := map[string]any{"key": encoded}
	c := newCrypter(t, opts)
	d, err := local.New().NewDecrypter(opts, validator.New())
	require.NoError(t, err)

	ciphertext, wrapped, err := c.Encrypt([]byte("hello tram"), []byte("context a"))
	require.NoError(t, err)

	opened, err := d.Decrypt(context.Background(), wrapped, ciphertext, []byte("context a"))
	require.NoError(t, err)
	assert.Equal(t, []byte("hello tram"), opened)

	_, err = d.Decrypt(context.Background(), wrapped, ciphertext, []byte("context b"))
	require.ErrorIs(t, err, local.ErrDecryptionFailed)
}

func TestDecryptRefusesAnotherWrappedKey(t *testing.T) {
	t.Parallel()
	encoded := testKey(t)
	opts := map[string]any{"key": encoded}
	c := newCrypter(t, opts)
	d, err := local.New().NewDecrypter(opts, validator.New())
	require.NoError(t, err)
	ciphertext, wrapped, err := c.Encrypt([]byte("hello tram"), nil)
	require.NoError(t, err)

	altered := bytes.Clone(wrapped)
	altered[0] ^= 1
	_, err = d.Decrypt(context.Background(), altered, ciphertext, nil)
	require.ErrorIs(t, err, local.ErrDecryptionFailed)
	_, err = d.Decrypt(context.Background(), wrapped[:32], ciphertext, nil)
	require.ErrorIs(t, err, local.ErrDecryptionFailed)
	_, err = d.Decrypt(context.Background(), nil, ciphertext, nil)
	require.ErrorIs(t, err, local.ErrDecryptionFailed)

	other := make([]byte, 32)
	other[0] = 1
	d2, err := local.New().
		NewDecrypter(map[string]any{"key": base64.StdEncoding.EncodeToString(other)}, validator.New())
	require.NoError(t, err)
	_, err = d2.Decrypt(context.Background(), wrapped, ciphertext, nil)
	require.ErrorIs(t, err, local.ErrDecryptionFailed)
}

func TestKeyFromEnv(t *testing.T) {
	encoded := testKey(t)
	t.Setenv("TRAM_TEST_KEY", encoded)
	c := newCrypter(t, map[string]any{"key_env": "TRAM_TEST_KEY"})
	_, _, err := c.Encrypt([]byte("x"), nil)
	require.NoError(t, err)
}

func TestKeyFromFile(t *testing.T) {
	t.Parallel()
	encoded := testKey(t)
	path := filepath.Join(t.TempDir(), "key")
	require.NoError(t, os.WriteFile(path, []byte(encoded+"\n"), 0o600))
	c := newCrypter(t, map[string]any{"key_file": path})
	_, _, err := c.Encrypt([]byte("x"), nil)
	require.NoError(t, err)
}

func TestExactlyOneKeySource(t *testing.T) {
	t.Parallel()
	encoded := testKey(t)
	_, err := local.New().NewCrypter(map[string]any{"key": encoded, "key_env": "X"}, validator.New(), nil)
	require.ErrorIs(t, err, local.ErrInvalidKey)
	_, err = local.New().NewCrypter(map[string]any{}, validator.New(), nil)
	require.ErrorIs(t, err, local.ErrInvalidKey)
}

func TestInvalidKey(t *testing.T) {
	t.Parallel()
	_, err := local.New().
		NewCrypter(map[string]any{"key": base64.StdEncoding.EncodeToString([]byte("short"))}, validator.New(), nil)
	require.ErrorIs(t, err, local.ErrInvalidKey)
	_, err = local.New().NewCrypter(map[string]any{"key": "not-base64!!"}, validator.New(), nil)
	require.ErrorIs(t, err, local.ErrInvalidKey)
}
