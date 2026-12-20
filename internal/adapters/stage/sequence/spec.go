// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

// Default names of the attributes the stage writes and the sequence check
// stage reads.
const (
	DefaultEpochAttr  = "tram.seq.epoch"
	DefaultNumberAttr = "tram.seq.number"
	DefaultCountAttr  = "tram.seq.count"
	DefaultBurnedAttr = "tram.seq.burned"
	DefaultClosedAttr = "tram.seq.closed"
)

// Spec is the spec of a sequence stage.
type Spec struct {
	// CEL expressions per signal that return the key a record is numbered by,
	// e.g. a tenant. Every signal counts on its own. Records of a signal
	// without an expression, and records whose key is empty, pass unnumbered.
	Key KeySpec `json:"key" validate:"required"`
	// Attribute that receives the epoch: a UUIDv7 created with the counter of
	// a key, which starts at 1 in every epoch.
	EpochAttr string `json:"epoch_attr,omitempty" default:"tram.seq.epoch"`
	// Attribute that receives the number of the event for the record's key.
	NumberAttr string `json:"number_attr,omitempty" default:"tram.seq.number"`
	// Attribute that receives how many records of the key the event holds.
	CountAttr string `json:"count_attr,omitempty" default:"tram.seq.count"`
	// How long the counter of a key is kept without events, as a Go duration;
	// the next event of the key starts a new epoch. `0s` keeps every counter
	// as long as the stage runs.
	IdleTTL string `json:"idle_ttl,omitempty" default:"0s"`
	// Send a burn marker when an event fails after it was numbered: per log
	// key of the event, one log record with the attributes of the key's first
	// record, its epoch and number and `burned_attr`, but no body and no
	// count. A sequence check, or any consumer, then counts the number as
	// burned instead of lost. Only logs get markers, as a marker data point or
	// span would change the data of receivers that do not know it; needs
	// `key.logs`.
	BurnMarkers bool `json:"burn_markers,omitempty"`
	// Attribute that marks a burn marker, set to true.
	BurnedAttr string `json:"burned_attr,omitempty" default:"tram.seq.burned"`
	// Send a close marker when an epoch ends: when the stage stops, or
	// `idle_ttl` or `max_keys` forgets a counter. Per log key, one log record
	// with the attributes, resource and scope of the first record of its
	// epoch, the epoch, the epoch's next number and `closed_attr`, but no body
	// and no count. As the highest number of its epoch, it reveals the numbers
	// lost before it, to a sequence check or any consumer that looks for gaps.
	// Only logs get markers; needs `key.logs`.
	CloseMarkers bool `json:"close_markers,omitempty"`
	// Attribute that marks a close marker, set to true.
	ClosedAttr string `json:"closed_attr,omitempty" default:"tram.seq.closed"`
	// Most events of burn or close markers waiting to be sent. A marker
	// that cannot be sent is retried until it is, so while its path is down,
	// e.g. the broker or the object storage of a claim check, markers queue
	// up; beyond this many, further markers are dropped and their numbers
	// stay gaps. Size it as failed events per second times the outage to
	// bridge; a marker takes about 2 to 4 KB. 0 means 1024.
	MarkerQueue int `json:"marker_queue,omitempty" validate:"min=0" default:"1024"`
	// Most bytes of burn or close markers waiting to be sent, measured
	// encoded, like max_bytes of a batch stage; in memory they take about two
	// to three times as much. Applies besides marker_queue: whichever is
	// reached first drops further markers. 0 means no limit.
	MarkerQueueBytes int `json:"marker_queue_bytes,omitempty" validate:"min=0" default:"0 (no limit)"`
	// Most bytes, encoded, of one event of markers sent together after a
	// failure. Keep it below the limits further down, like the max_bytes of
	// a batch stage or a broker's message size. 0 means 1 MiB.
	MarkerBatchBytes int `json:"marker_batch_bytes,omitempty" validate:"omitempty,min=1024" default:"1048576 (1 MiB)"`
	// Most keys counted at once; beyond it the key idle the longest is
	// forgotten and starts a new epoch with its next event. 0 means no limit.
	MaxKeys int `json:"max_keys,omitempty" validate:"min=0" default:"0"`
}

// KeySpec holds a CEL expression per signal.
type KeySpec struct {
	// CEL expression returning the key of a log record.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the key of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the key of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}
