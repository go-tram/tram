// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package local

import "crypto/cipher"

// Exported for the tests of AES Key Wrap.

var ErrUnwrap = errUnwrap

func WrapKey(kek cipher.Block, key []byte) []byte { return wrapKey(kek, key) }

func UnwrapKey(kek cipher.Block, wrapped []byte) ([]byte, error) { return unwrapKey(kek, wrapped) }
