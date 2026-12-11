// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package decryption

import "errors"

var (
	// ErrDecryptionFailed is returned when decrypting an entry fails: a target
	// that is no JWE, or one that was corrupted or altered.
	ErrDecryptionFailed = errors.New("decryption failed")
	// ErrAlgorithmUnsupported is returned when an entry was encrypted with a
	// content encryption this stage does not know.
	ErrAlgorithmUnsupported = errors.New("encryption algorithm not supported")
	// ErrKeyMismatch is returned when an entry's key or key algorithm differs
	// from the decrypter's, e.g. after a key rotation.
	ErrKeyMismatch = errors.New("encryption key mismatch")
	// ErrContextMismatch is returned when an entry's JWE was sealed for
	// another target attribute or signal, i.e. it was moved.
	ErrContextMismatch = errors.New("encrypted for another attribute or signal")
	// ErrTargetNotString is returned when the target attribute of an entry
	// is not a string, so it was not written by an encryption stage.
	ErrTargetNotString = errors.New("target attribute is not a string")
)
