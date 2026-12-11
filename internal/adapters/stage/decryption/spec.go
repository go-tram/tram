// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package decryption

// Spec is the spec of a decryption stage. The driver's options are under the
// driver's name, e.g. `local: {key: ...}` or `stackit-kms: {project_id: ...}`,
// and are passed to the driver.
type Spec struct {
	// Key source: `local` or `stackit-kms`; its options go under a key of the same
	// name.
	Driver string `json:"driver" validate:"required"`
	// Attribute that holds the encrypted fields as a JWE; has to match the
	// `target` of the encryption stage. Which fields it holds is part of what
	// is encrypted, so they need not be listed here.
	Target string `json:"target,omitempty" default:"tram.encrypted"`
}
