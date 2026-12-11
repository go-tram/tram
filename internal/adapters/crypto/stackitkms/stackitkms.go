// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package stackitkms is the crypto driver for the STACKIT Key Management
// Service. It encrypts with a local data key and wraps that key with the KMS
// key (envelope encryption), so the KMS is called once per data key, not per
// record; data keys are replaced as [datakey.Rotator] describes. Consumers
// unwrap the wrapped data key with the KMS Decrypt operation and decrypt the
// payload locally.
package stackitkms

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"

	"github.com/go-playground/validator/v10"
	"github.com/stackitcloud/stackit-sdk-go/core/config"
	kms "github.com/stackitcloud/stackit-sdk-go/services/kms/v1api"

	"github.com/go-tram/tram/internal/adapters/crypto/datakey"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/ports"
)

// Name is the driver's name in a component spec's `driver` field.
const Name = "stackit-kms"

var (
	// ErrKMS is returned when the KMS key cannot be used, e.g. the options
	// are incomplete or wrapping the data key fails.
	ErrKMS = errors.New("STACKIT KMS error")
	// ErrDecryptionFailed is returned when a ciphertext does not decrypt, e.g.
	// because the data is corrupted.
	ErrDecryptionFailed = errors.New("decryption failed")
)

// Spec holds the driver's options, under `stackit-kms:` in a component spec.
// In a Kubernetes Line resource, Token can be a secretKeyRef, which the
// operator resolves.
type Spec struct {
	// STACKIT project UUID.
	ProjectID string `json:"project_id" validate:"required"`
	// Region of the key ring, e.g. `eu01`.
	Region string `json:"region" validate:"required"`
	// Key ring UUID.
	KeyRingID string `json:"keyring_id" validate:"required"`
	// Key UUID.
	KeyID string `json:"key_id" validate:"required"`
	// Version of the key that wraps the data keys.
	KeyVersion int64 `json:"key_version" validate:"required,min=1"`
	// KMS API base URL.
	Endpoint string `json:"endpoint,omitempty" default:"https://kms.api.<region>.stackit.cloud"`
	// Bearer token of a STACKIT service account.
	Token string `json:"token,omitempty" default:"SDK default auth"`
}

// Driver creates crypters and decrypters backed by a STACKIT KMS key.
type Driver struct{}

var _ interface {
	NewCrypter(map[string]any, *validator.Validate, *slog.Logger) (ports.Crypter, error)
	NewDecrypter(map[string]any, *validator.Validate) (ports.Decrypter, error)
} = Driver{}

// New returns the STACKIT KMS driver.
func New() Driver { return Driver{} }

// NewCrypter generates a data key, wraps it with the KMS key and returns the
// crypter that encrypts with the data key.
func (d Driver) NewCrypter(
	opts map[string]any,
	validator *validator.Validate,
	logger *slog.Logger,
) (ports.Crypter, error) {
	spec, client, err := d.parse(opts, validator)
	if err != nil {
		return nil, err
	}
	k := &kmsKey{spec: spec, client: client}
	rotator, err := datakey.NewRotator(context.Background(), k.newDataKey, logger)
	if err != nil {
		return nil, err
	}
	return &crypter{Rotator: rotator, keyID: keyID(spec)}, nil
}

// NewDecrypter returns a decrypter that unwraps the records' wrapped data keys
// with the KMS key and decrypts with them.
func (d Driver) NewDecrypter(opts map[string]any, validator *validator.Validate) (ports.Decrypter, error) {
	spec, client, err := d.parse(opts, validator)
	if err != nil {
		return nil, err
	}
	k := &kmsKey{spec: spec, client: client}
	return &decrypter{keyID: keyID(spec), cache: datakey.NewCache(k.unwrap)}, nil
}

func (Driver) parse(opts map[string]any, validator *validator.Validate) (*Spec, *kms.APIClient, error) {
	spec, err := domain.ParseSpec(opts, new(Spec))
	if err != nil {
		return nil, nil, err
	}
	if err = validator.Struct(spec); err != nil {
		return nil, nil, err
	}
	endpoint := spec.Endpoint
	if endpoint == "" {
		endpoint = fmt.Sprintf("https://kms.api.%s.stackit.cloud", spec.Region)
	}
	clientOpts := []config.ConfigurationOption{config.WithEndpoint(endpoint)}
	if spec.Token != "" {
		clientOpts = append(clientOpts, config.WithToken(spec.Token))
	}
	client, err := kms.NewAPIClient(clientOpts...)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: failed to create KMS client: %w", ErrKMS, err)
	}
	return spec, client, nil
}

func keyID(spec *Spec) string {
	return fmt.Sprintf("stackit-kms:%s/%s/%s/%s:%d",
		spec.ProjectID, spec.Region, spec.KeyRingID, spec.KeyID, spec.KeyVersion)
}

// kmsKey is the KMS key that wraps the data keys.
type kmsKey struct {
	spec   *Spec
	client *kms.APIClient
}

// newDataKey is the [datakey.Source] of the driver: a random data key,
// wrapped by the KMS.
func (k *kmsKey) newDataKey(ctx context.Context) ([]byte, []byte, error) {
	key, err := datakey.Generate()
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %w", ErrKMS, err)
	}
	s := k.spec
	resp, err := k.client.DefaultAPI.Encrypt(ctx, s.ProjectID, s.Region, s.KeyRingID, s.KeyID, s.KeyVersion).
		EncryptPayload(kms.EncryptPayload{Data: base64.StdEncoding.EncodeToString(key)}).
		Execute()
	if err != nil {
		return nil, nil, fmt.Errorf("%w: failed to wrap the data key: %w", ErrKMS, err)
	}
	wrapped, err := base64.StdEncoding.DecodeString(resp.GetData())
	if err != nil || len(wrapped) == 0 {
		return nil, nil, fmt.Errorf("%w: KMS returned no valid wrapped key", ErrKMS)
	}
	return key, wrapped, nil
}

// unwrap returns the data key the KMS wrapped, with the KMS Decrypt
// operation.
func (k *kmsKey) unwrap(ctx context.Context, wrapped []byte) ([]byte, error) {
	s := k.spec
	resp, err := k.client.DefaultAPI.Decrypt(ctx, s.ProjectID, s.Region, s.KeyRingID, s.KeyID, s.KeyVersion).
		DecryptPayload(kms.DecryptPayload{Data: base64.StdEncoding.EncodeToString(wrapped)}).
		Execute()
	if err != nil {
		return nil, fmt.Errorf("%w: failed to unwrap the data key: %w", ErrKMS, err)
	}
	key, err := base64.StdEncoding.DecodeString(resp.GetData())
	if err != nil || len(key) != datakey.Size {
		return nil, fmt.Errorf("%w: KMS returned no valid data key", ErrKMS)
	}
	return key, nil
}

// crypter encrypts with data keys the KMS wraps.
type crypter struct {
	*datakey.Rotator

	keyID string
}

func (c *crypter) KeyID() string { return c.keyID }

// KeyAlgorithm is `stackit-kms`: the data key is wrapped by the STACKIT KMS.
func (c *crypter) KeyAlgorithm() string { return Name }

// decrypter unwraps the records' wrapped data keys with the KMS and decrypts
// with them. Unwrapped data keys are cached in memory, so the KMS is called
// once per data key, not per record.
type decrypter struct {
	keyID string
	cache *datakey.Cache
}

// Decrypt unwraps wrappedKey with the KMS (unless cached) and opens the
// AES-256-GCM ciphertext with the data key.
func (d *decrypter) Decrypt(ctx context.Context, wrappedKey, ciphertext, aad []byte) ([]byte, error) {
	if len(wrappedKey) == 0 {
		return nil, fmt.Errorf("%w: record has no wrapped data key", ErrKMS)
	}
	plaintext, err := d.cache.Open(ctx, wrappedKey, ciphertext, aad)
	if errors.Is(err, datakey.ErrDecryptionFailed) {
		return nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
	}
	return plaintext, err
}

func (d *decrypter) KeyID() string { return d.keyID }

// KeyAlgorithm is `stackit-kms`, the JWE `alg` its crypter writes.
func (d *decrypter) KeyAlgorithm() string { return Name }
