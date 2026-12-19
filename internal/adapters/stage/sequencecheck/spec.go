// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

// Spec is the spec of a sequence check stage.
type Spec struct {
	// Attribute holding the epoch, as the sequence stage writes it.
	EpochAttr string `json:"epoch_attr,omitempty" default:"tram.seq.epoch"`
	// Attribute holding the number of the event for the record's key.
	NumberAttr string `json:"number_attr,omitempty" default:"tram.seq.number"`
	// Attribute holding how many records of the key the numbered event held.
	CountAttr string `json:"count_attr,omitempty" default:"tram.seq.count"`
	// Attribute that marks a burn marker of the sequence stage: it settles its
	// number as burned instead of lost.
	BurnedAttr string `json:"burned_attr,omitempty" default:"tram.seq.burned"`
	// Attribute that marks a close marker of the sequence stage: the highest
	// number of its epoch, which the stage sent when the epoch ended.
	ClosedAttr string `json:"closed_attr,omitempty" default:"tram.seq.closed"`
	// How long a missing number, or a number with records missing, may still
	// arrive before it counts as lost or incomplete, as a Go duration.
	GapTimeout string `json:"gap_timeout,omitempty" default:"5m"`
	// How long an epoch is tracked without events, as a Go duration. `0s`
	// tracks every epoch as long as the stage runs; a forgotten epoch starts
	// anew with its next number, so a gap across the pause goes unseen.
	IdleTTL string `json:"idle_ttl,omitempty" default:"0s"`
	// Optional CEL expressions per signal returning the key of a record, e.g.
	// its tenant, to name it in the log when its numbers are lost. The epoch
	// alone identifies the sequence; the key is only for people.
	Key KeySpec `json:"key,omitzero"`
}

// KeySpec holds a CEL expression per signal.
type KeySpec struct {
	// CEL expression returning the key of a log record.
	Logs string `json:"logs,omitempty"`
	// CEL expression returning the key of a metric data point.
	Metrics string `json:"metrics,omitempty"`
	// CEL expression returning the key of a span.
	Traces string `json:"traces,omitempty"`
}
