// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap

const (
	// LevelRecord reads the source attribute from the record itself, the
	// default.
	LevelRecord = "record"
	// LevelResource reads the source attribute from the record's resource.
	LevelResource = "resource"
)

// Spec is the spec of a value map stage. The driver's options are under the
// driver's name, e.g. `static: {table: ...}`, and are passed to the driver.
type Spec struct {
	// Where the table is kept: `static` (in the spec or a file) or `nats_kv` (a
	// NATS JetStream key-value bucket).
	Driver string `json:"driver" validate:"required"`
	// Attribute whose value is looked up.
	SourceAttr string `json:"source_attr" validate:"required"`
	// Attribute set to the result of the lookup. An existing attribute of that
	// name is replaced. A record whose source value maps to several values is
	// passed on once per value, each copy with one of them.
	TargetAttr string `json:"target_attr" validate:"required"`
	// Value set when the source attribute is missing or its value has no table
	// entry.
	Default string `json:"default" validate:"required"`
	// Level the source attribute is read from: `record` (the record's own
	// attributes) or `resource` (the attributes of the record's resource).
	Level string `json:"level,omitempty" validate:"omitempty,oneof=record resource" default:"record"`
	// How long the stage waits for the first complete copy of its table before
	// the stream's source starts, and an event before it fails. A table kept
	// outside the spec, like `nats_kv`, is loaded when the stream starts.
	ReadyTimeout string `json:"ready_timeout,omitempty" default:"1m"`
}
