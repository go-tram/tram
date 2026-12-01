// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package batch

type Spec struct {
	// Flushes once the batch holds at least this many records (log records, metric
	// data points and spans). Events are never split, so a batch can exceed it by
	// the size of the last event.
	MaxRecords int `json:"max_records,omitempty" validate:"omitempty,min=1" default:"8192"`
	// Flushes a batch before the next event would take it over this many bytes of
	// encoded OTLP data. Without it, the size is not limited.
	MaxBytes int `json:"max_bytes,omitempty" validate:"omitempty,min=1"`
	// Flushes a batch this long after its first event arrived.
	Timeout string `json:"timeout,omitempty" default:"200ms"`
}
