// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package table is the contract between the value map stage and its drivers:
// a driver opens the lookup table of a stage from the options under its name,
// e.g. static or nats_kv. The stage looks up every record in a local copy of
// the table, which the driver loads and keeps up to date.
package table

import (
	"log/slog"
	"time"
)

// Driver opens the table of a value map stage from the options under its
// name. Open validates the options but does no I/O that can fail for a while,
// like connecting to a server: stages are also created only to validate a
// stream and stopped right away. Loading starts with [Table.Start].
type Driver interface {
	Open(opts map[string]any, logger *slog.Logger) (Table, error)
}

// Table is a lookup table of a value map stage: a key, the value of the
// stage's source attribute, maps to a list of values. Its methods are safe for
// concurrent use.
type Table interface {
	// Start begins loading the table and keeping it up to date until Close. It
	// returns at once; Ready reports when the first copy is complete. Start is
	// called at most once.
	Start()
	// Ready is closed once the table holds its first complete copy. Lookups
	// before that find nothing.
	Ready() <-chan struct{}
	// Lookup returns the values key maps to, from the local copy, and whether
	// the table holds key. The values must not be modified. A key with an
	// empty list counts as not held.
	Lookup(key string) ([]string, bool)
	// Stats describes the local copy.
	Stats() Stats
	// Close stops keeping the table up to date and releases its resources. A
	// table that was never started closes as well.
	Close() error
}

// Stats describes the local copy of a table, for the metrics of the stage.
type Stats struct {
	// Keys is the number of keys the copy holds.
	Keys int
	// Values is the number of values of all keys together.
	Values int
	// Synced is when the copy was last known to be complete and current; the
	// zero time before the first copy is complete.
	Synced time.Time
	// Connected reports whether the table is connected to where it is kept,
	// always true for a table that is not kept elsewhere.
	Connected bool
	// Puts, Deletes and Resyncs count the updates applied to the copy since
	// the table was opened: added values, removed values and complete reloads.
	Puts, Deletes, Resyncs int64
}
