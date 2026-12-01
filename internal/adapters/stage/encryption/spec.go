// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package encryption

// Spec is the spec of an encryption stage. The driver's options are under the
// driver's name, e.g. `local: {key: ...}` or `stackit-kms: {project_id: ...}`,
// and are passed to the driver.
type Spec struct {
	// Key source: `local` or `stackit-kms`; its options go under a key of the same
	// name.
	Driver string `json:"driver" validate:"required"`
	// Payload encryption algorithm.
	Algorithm string `json:"algorithm,omitempty" validate:"omitempty,oneof=aes-256-gcm" default:"aes-256-gcm"`
	// Record attributes to encrypt besides the body (string values only).
	Attributes []string `json:"attributes,omitempty"`
	// Prefix of the marker attributes set on every encrypted record
	// (`<prefix>.algorithm`, `<prefix>.key_id`, `<prefix>.wrapped_key`); set a
	// neutral prefix if the attribute names should not reveal the product.
	MarkerPrefix string `json:"marker_prefix,omitempty" default:"tram.encryption"`
}
