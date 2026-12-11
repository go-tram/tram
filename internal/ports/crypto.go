// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ports

import "context"

// Crypter encrypts payloads with a key its driver holds. Implementations
// must be safe for concurrent use.
type Crypter interface {
	// Encrypt returns the nonce, ciphertext and tag of plaintext under a data
	// key, and that data key wrapped with the driver's key, which a consumer
	// unwraps to decrypt. The data key changes over time, so the wrapped key
	// belongs to this ciphertext only. aad is authenticated but not
	// encrypted: decryption needs the same aad, so a ciphertext cannot be
	// moved to another context. It may be nil.
	Encrypt(plaintext, aad []byte) (sealed, wrappedKey []byte, err error)
	// KeyID identifies the key that wraps the data keys and its version, e.g.
	// for a consumer to choose its decryption key.
	KeyID() string
	// KeyAlgorithm is the JWE `alg` (RFC 7518) of the key that wraps the data
	// keys: `A256KW` for a local key, or the name of the KMS, e.g.
	// `stackit-kms`.
	KeyAlgorithm() string
}

// Decrypter decrypts payloads an encryption stage produced. Implementations
// must be safe for concurrent use.
type Decrypter interface {
	// Decrypt returns the plaintext of ciphertext (nonce, ciphertext and
	// tag). wrappedKey is the wrapped data key Encrypt returned with it,
	// which is unwrapped with the driver's key first. aad has to be the one
	// the ciphertext was encrypted with.
	Decrypt(ctx context.Context, wrappedKey, ciphertext, aad []byte) ([]byte, error)
	// KeyID identifies the key and its version the decrypter expects, e.g. to
	// compare against a record's encryption attribute.
	KeyID() string
	// KeyAlgorithm is the JWE `alg` the decrypter reads, the same its
	// driver's crypter writes.
	KeyAlgorithm() string
}
