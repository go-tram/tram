// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package local_test

import (
	"crypto/aes"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/crypto/local"
)

func unhex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

// TestKeyWrapRFC3394 is the test vector of RFC 3394, 4.6: 256 bits of key
// data with a 256-bit KEK.
func TestKeyWrapRFC3394(t *testing.T) {
	t.Parallel()
	block, err := aes.NewCipher(unhex(t, "000102030405060708090A0B0C0D0E0F101112131415161718191A1B1C1D1E1F"))
	require.NoError(t, err)
	key := unhex(t, "00112233445566778899AABBCCDDEEFF000102030405060708090A0B0C0D0E0F")
	want := unhex(t, "28C9F404C4B810F4CBCCB35CFB87F8263F5786E2D80ED326CBC7F0E71A99F43BFB988B9B7A02DD21")

	assert.Equal(t, want, local.WrapKey(block, key))
	unwrapped, err := local.UnwrapKey(block, want)
	require.NoError(t, err)
	assert.Equal(t, key, unwrapped)

	altered := append([]byte(nil), want...)
	altered[len(altered)-1] ^= 1
	_, err = local.UnwrapKey(block, altered)
	require.ErrorIs(t, err, local.ErrUnwrap)
	_, err = local.UnwrapKey(block, want[:16])
	require.ErrorIs(t, err, local.ErrUnwrap)
	_, err = local.UnwrapKey(block, want[:39])
	require.ErrorIs(t, err, local.ErrUnwrap)
}
