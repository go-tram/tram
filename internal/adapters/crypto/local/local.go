// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package local is the crypto driver whose AES-256 key the spec provides
// directly, through an environment variable or a file. The key does not
// encrypt records: it wraps the data keys that do (JWE `alg` A256KW), which
// are replaced as [datakey.Rotator] describes.
package local

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"

	"github.com/go-playground/validator/v10"

	"github.com/go-tram/tram/internal/adapters/crypto/datakey"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/ports"
)

// Name is the driver's name in a component spec's `driver` field.
const Name = "local"

// KeyAlgorithm is the JWE `alg` of a local key: AES Key Wrap with a 256-bit
// key (RFC 7518, 4.4) of the data key.
const KeyAlgorithm = "A256KW"

// keySize is the size of an AES-256 key in bytes.
const keySize = 32

var (
	// ErrInvalidKey is returned when the key is not exactly one of key,
	// key_env and key_file, or does not decode to a 32-byte AES-256 key.
	ErrInvalidKey = errors.New("invalid key")
	// ErrDecryptionFailed is returned when the ciphertext does not open with
	// the key, e.g. because the key is wrong or the data is corrupted.
	ErrDecryptionFailed = errors.New("decryption failed")
	// errWrappedKeySize is a wrapped key that is not a wrapped data key.
	errWrappedKeySize = errors.New("wrapped key of the wrong size")
)

// Spec holds the local driver's options, under `local:` in a component spec.
// Exactly one of Key, KeyEnv and KeyFile has to be set. In a Kubernetes
// Line resource, Key can be a secretKeyRef, which the operator resolves.
type Spec struct {
	// Base64-encoded 32-byte key; exactly one of `key`, `key_env`, `key_file`.
	Key string `json:"key,omitempty"`
	// Environment variable holding the base64-encoded key.
	KeyEnv string `json:"key_env,omitempty"`
	// File holding the base64-encoded key.
	KeyFile string `json:"key_file,omitempty"`
}

// Driver creates crypters and decrypters with a local key.
type Driver struct{}

var _ interface {
	NewCrypter(map[string]any, *validator.Validate, *slog.Logger) (ports.Crypter, error)
	NewDecrypter(map[string]any, *validator.Validate) (ports.Decrypter, error)
} = Driver{}

// New returns the local driver.
func New() Driver { return Driver{} }

// NewCrypter creates a crypter from the driver's options.
func (Driver) NewCrypter(
	opts map[string]any,
	validator *validator.Validate,
	logger *slog.Logger,
) (ports.Crypter, error) {
	k, err := parse(opts, validator)
	if err != nil {
		return nil, err
	}
	rotator, err := datakey.NewRotator(context.Background(), k.newDataKey, logger)
	if err != nil {
		return nil, err
	}
	return &crypter{Rotator: rotator, kek: k}, nil
}

// NewDecrypter creates a decrypter from the driver's options.
func (Driver) NewDecrypter(opts map[string]any, validator *validator.Validate) (ports.Decrypter, error) {
	k, err := parse(opts, validator)
	if err != nil {
		return nil, err
	}
	return &decrypter{kek: k, cache: datakey.NewCache(k.unwrap)}, nil
}

func parse(opts map[string]any, validator *validator.Validate) (*kek, error) {
	spec, err := domain.ParseSpec(opts, new(Spec))
	if err != nil {
		return nil, err
	}
	if err = validator.Struct(spec); err != nil {
		return nil, err
	}
	key, err := readKey(spec)
	if err != nil {
		return nil, err
	}
	return newKEK(key)
}

// readKey returns the key exactly one of the spec's fields provides.
func readKey(spec *Spec) ([]byte, error) {
	sources := []string{spec.Key, spec.KeyEnv, spec.KeyFile}
	set := 0
	for _, s := range sources {
		if s != "" {
			set++
		}
	}
	if set != 1 {
		return nil, fmt.Errorf("%w: exactly one of key, key_env and key_file has to be set", ErrInvalidKey)
	}

	encoded := spec.Key
	if spec.KeyEnv != "" {
		encoded = os.Getenv(spec.KeyEnv)
		if encoded == "" {
			return nil, fmt.Errorf("%w: environment variable %s is empty", ErrInvalidKey, spec.KeyEnv)
		}
	}
	if spec.KeyFile != "" {
		data, err := os.ReadFile(spec.KeyFile)
		if err != nil {
			return nil, fmt.Errorf("%w: failed to read key file: %w", ErrInvalidKey, err)
		}
		encoded = string(data)
	}

	key, err := base64.StdEncoding.DecodeString(trimSpace(encoded))
	if err != nil || len(key) != keySize {
		return nil, fmt.Errorf("%w: the key must be base64-encoded and %d bytes long", ErrInvalidKey, keySize)
	}
	return key, nil
}

func trimSpace(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r' || s[len(s)-1] == ' ' || s[len(s)-1] == '\t') {
		s = s[:len(s)-1]
	}
	return s
}

// kek is the configured key, which wraps the data keys.
type kek struct {
	block cipher.Block
	id    string
}

func newKEK(key []byte) (*kek, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidKey, err)
	}
	sum := sha256.Sum256(key)
	return &kek{block: block, id: "local:sha256:" + hex.EncodeToString(sum[:8])}, nil
}

// newDataKey is the [datakey.Source] of the driver: a random data key,
// wrapped with the configured key.
func (k *kek) newDataKey(context.Context) ([]byte, []byte, error) {
	key, err := datakey.Generate()
	if err != nil {
		return nil, nil, err
	}
	return key, wrapKey(k.block, key), nil
}

func (k *kek) unwrap(_ context.Context, wrapped []byte) ([]byte, error) {
	if len(wrapped) != datakey.Size+semiblock {
		return nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, errWrappedKeySize)
	}
	key, err := unwrapKey(k.block, wrapped)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
	}
	return key, nil
}

// crypter encrypts with data keys the configured key wraps.
type crypter struct {
	*datakey.Rotator

	kek *kek
}

func (c *crypter) KeyID() string { return c.kek.id }

// KeyAlgorithm is A256KW: the configured key wraps the data key.
func (c *crypter) KeyAlgorithm() string { return KeyAlgorithm }

// decrypter unwraps the data keys with the configured key and decrypts.
type decrypter struct {
	kek   *kek
	cache *datakey.Cache
}

// Decrypt unwraps wrappedKey and opens ciphertext (nonce, ciphertext and
// tag) with the data key.
func (d *decrypter) Decrypt(ctx context.Context, wrappedKey, ciphertext, aad []byte) ([]byte, error) {
	plaintext, err := d.cache.Open(ctx, wrappedKey, ciphertext, aad)
	if errors.Is(err, datakey.ErrDecryptionFailed) {
		return nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
	}
	return plaintext, err
}

func (d *decrypter) KeyID() string { return d.kek.id }

// KeyAlgorithm is A256KW, the JWE `alg` its crypter writes.
func (d *decrypter) KeyAlgorithm() string { return KeyAlgorithm }
