// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package objectstorage

// Spec is the spec of an object storage sink. The driver's options are under
// the driver's name, e.g. `s3: {bucket: ...}`, and are passed to the driver.
type Spec struct {
	// The storage API: `s3` (AWS and S3-compatible stores).
	Driver string `json:"driver" validate:"required"`

	// CEL key prefix expression for each signal to upload.
	ObjectKey *ObjectKeySpec `json:"object_key" validate:"required"`

	// Extension appended to generated object names.
	FilenameExtension string `json:"filename_extension,omitempty" default:"pb"`
	// Append a UUIDv7 before the extension so every upload gets its own key and keys with the same prefix sort
	// by creation time. Without it, a later upload to the same key overwrites the object.
	FilenameAppendUUID *bool `json:"filename_append_uuid,omitempty" default:"true"`
	// Timeout for each object upload as a Go duration. Use 0s for no timeout.
	Timeout string `json:"timeout,omitempty" default:"5s"`
	// Compresses every object: `none`, `gzip` or `zstd`. Adds `.gz` or `.zst` to the
	// name and sets the object's content encoding.
	Compression string `json:"compression,omitempty" validate:"omitempty,oneof=none gzip zstd" default:"none"`
}

// ObjectKeySpec holds a CEL expression per signal; signals without an expression
// are not uploaded.
type ObjectKeySpec struct {
	// CEL expression returning the key prefix of a log record.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the key prefix of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the key prefix of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}
