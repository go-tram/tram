// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package decryption

// Spec is the spec of a decryption stage. The driver's options are under the
// driver's name, e.g. `local: {key: ...}` or `stackit-kms: {project_id: ...}`,
// and are passed to the driver. The driver has to be the one the encryption
// stage used, with the same key.
type Spec struct {
	// Key source: `local` or `stackit-kms`; its options go under a key of the same
	// name.
	Driver string `json:"driver" validate:"required"`
	// Payload encryption algorithm of the records; must match the records'
	// `tram.encryption.algorithm`.
	Algorithm string `json:"algorithm,omitempty" validate:"omitempty,oneof=aes-256-gcm" default:"aes-256-gcm"`
	// Record attributes to decrypt besides the body; list the same ones the
	// encryption stage encrypted.
	Attributes []string `json:"attributes,omitempty"`
	// Prefix of the marker attributes on encrypted records; has to match the
	// prefix the records were encrypted with.
	MarkerPrefix string `json:"marker_prefix,omitempty" default:"tram.encryption"`
}
