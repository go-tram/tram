// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package local

import (
	"crypto/cipher"
	"crypto/subtle"
	"encoding/binary"
	"errors"
)

// AES Key Wrap (RFC 3394), the key wrapping of the JWE `alg` A256KW
// (RFC 7518, 4.4).

const (
	// semiblock is the 64-bit unit key wrap works in.
	semiblock = 8
	// wrapRounds is the number of rounds over all semiblocks.
	wrapRounds = 6
)

// defaultIV is the initial value of RFC 3394, 2.2.3.1.
const defaultIV uint64 = 0xa6a6a6a6a6a6a6a6

// errUnwrap is a wrapped key that does not unwrap with the key.
var errUnwrap = errors.New("wrapped key does not unwrap with the key")

// wrapKey wraps key, a multiple of 8 bytes and at least 16, with kek.
func wrapKey(kek cipher.Block, key []byte) []byte {
	n := len(key) / semiblock
	out := make([]byte, semiblock+len(key))
	copy(out[semiblock:], key)
	a := make([]byte, semiblock)
	binary.BigEndian.PutUint64(a, defaultIV)
	var block [2 * semiblock]byte
	for j := range wrapRounds {
		for i := 1; i <= n; i++ {
			r := out[i*semiblock : (i+1)*semiblock]
			copy(block[:semiblock], a)
			copy(block[semiblock:], r)
			kek.Encrypt(block[:], block[:])
			t := uint64(n*j + i)
			binary.BigEndian.PutUint64(a, binary.BigEndian.Uint64(block[:semiblock])^t)
			copy(r, block[semiblock:])
		}
	}
	copy(out, a)
	return out
}

// unwrapKey returns the key wrapped in wrapped with kek, or errUnwrap if
// its integrity check fails.
func unwrapKey(kek cipher.Block, wrapped []byte) ([]byte, error) {
	if len(wrapped) < 3*semiblock || len(wrapped)%semiblock != 0 {
		return nil, errUnwrap
	}
	n := len(wrapped)/semiblock - 1
	key := make([]byte, len(wrapped)-semiblock)
	copy(key, wrapped[semiblock:])
	a := make([]byte, semiblock)
	copy(a, wrapped[:semiblock])
	var block [2 * semiblock]byte
	for j := wrapRounds - 1; j >= 0; j-- {
		for i := n; i >= 1; i-- {
			r := key[(i-1)*semiblock : i*semiblock]
			t := uint64(n*j + i) //nolint:gosec // n and j are small and not negative.
			binary.BigEndian.PutUint64(block[:semiblock], binary.BigEndian.Uint64(a)^t)
			copy(block[semiblock:], r)
			kek.Decrypt(block[:], block[:])
			copy(a, block[:semiblock])
			copy(r, block[semiblock:])
		}
	}
	var iv [semiblock]byte
	binary.BigEndian.PutUint64(iv[:], defaultIV)
	if subtle.ConstantTimeCompare(a, iv[:]) != 1 {
		return nil, errUnwrap
	}
	return key, nil
}
