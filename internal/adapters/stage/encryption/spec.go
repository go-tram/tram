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
	// Content encryption; `aes-256-gcm` is the only one, the JWE `enc` `A256GCM`.
	Algorithm string `json:"algorithm,omitempty" validate:"omitempty,oneof=aes-256-gcm" default:"aes-256-gcm"`
	// Attribute that holds the encrypted fields of an entry, as one JWE
	// (RFC 7516) in compact serialization. The listed fields are removed; the
	// decryption stage, or any JWE library with the key, reads it.
	Target string `json:"target,omitempty" default:"tram.encrypted"`
	// Fields to encrypt, per signal; at least one signal needs fields. A signal
	// without fields passes unchanged.
	Fields Fields `json:"fields"`
}

// Fields are the fields to encrypt per signal: `body` (log records only) and
// `attributes["key"]` of the log record, span or data point. A field an entry
// does not have is skipped.
type Fields struct {
	// Fields of every log record, e.g. `body`, `attributes["user.email"]`.
	Logs []string `json:"logs,omitempty"`
	// Fields of every metric data point, e.g. `attributes["customer.name"]`.
	// Attributes identify a time series: every encrypted data point becomes a
	// series of its own in a time-series database.
	Metrics []string `json:"metrics,omitempty"`
	// Fields of every span, e.g. `attributes["db.statement"]`.
	Traces []string `json:"traces,omitempty"`
}
