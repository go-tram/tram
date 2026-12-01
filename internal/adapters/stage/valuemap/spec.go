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

type Spec struct {
	// Attribute whose value is looked up.
	SourceAttr string `json:"source_attr" validate:"required"`
	// Attribute set to the result of the lookup. An existing attribute of that
	// name is replaced.
	TargetAttr string `json:"target_attr" validate:"required"`
	// Value set when the source attribute is missing or its value has no table
	// entry.
	Default string `json:"default" validate:"required"`
	// Level the source attribute is read from: `record` (the record's own
	// attributes) or `resource` (the attributes of the record's resource).
	Level string `json:"level,omitempty" validate:"omitempty,oneof=record resource" default:"record"`
	// Embedded lookup table, source value to target value. In a Kubernetes
	// `Stream` resource, the table can come from config maps selected by label,
	// which keeps large tables out of the resource; see Config Maps.
	Table map[string]string `json:"table,omitempty" validate:"required_without=TableRef,excluded_with=TableRef"`
	// Path to a JSON file that holds the lookup table as an object of string
	// values, e.g. `{"value-a": "target-a"}`. Read once when the stage is created;
	// an unreadable file or invalid JSON is rejected. Exactly one of `table` and
	// `table_ref` has to be set.
	TableRef string `json:"table_ref,omitempty" validate:"required_without=Table,excluded_with=Table"`
}
