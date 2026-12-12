// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package encryption

import "errors"

var (
	// ErrNoFields is a spec that lists no field for any signal.
	ErrNoFields = errors.New("fields lists nothing to encrypt for any signal")
	// ErrEncryptionFailed is returned when encrypting an entry fails.
	ErrEncryptionFailed = errors.New("encryption failed")
)
