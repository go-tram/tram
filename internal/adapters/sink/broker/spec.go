// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker

// Spec is the spec of a broker sink. The driver's options are under the
// driver's name, e.g. `nats: {url: ...}`, and are passed to the driver.
type Spec struct {
	// The broker: `nats` (NATS JetStream), `kafka` (Apache Kafka and compatible
	// brokers) or `amqp` (AMQP 1.0).
	Driver string `json:"driver" validate:"required"`
	// CEL expressions per signal (`logs`, `metrics`, `traces`, at least one) that
	// return the destination of each record, e.g. the NATS subject. Signals
	// without an expression are not sent.
	Destination DestinationSpec `json:"destination" validate:"required"`
	// How many messages the sink sends before it waits for their acknowledgements.
	// The broker has to store them as they arrive.
	MaxPending int `json:"max_pending,omitempty" validate:"omitempty,min=1" default:"256"`

	// Spreads records over partitions, see Partitioning.
	Partition *PartitionSpec `json:"partition,omitempty"`

	// What the sink does with a message larger than the limit: `reject` the event,
	// or `split` its records over messages that fit, see Oversize.
	Oversize string `json:"oversize,omitempty" validate:"omitempty,oneof=reject split" default:"reject"`
	// Largest message body the sink sends, in bytes. The broker's own limit, e.g.
	// NATS `max_payload`, applies too, so this can only lower it.
	MaxPayloadBytes int `json:"max_payload_bytes,omitempty" validate:"omitempty,min=1024" default:"the broker's limit"`
	// Compresses every message body: `none`, `gzip` or `zstd`, see Compression.
	// Sources read compressed and plain bodies alike, so it needs no setting there.
	Compression string `json:"compression,omitempty" validate:"omitempty,oneof=none gzip zstd" default:"none"`

	// Stores message bodies as objects and sends a claim in their place, see Claim
	// check.
	ClaimCheck *ClaimCheckSpec `json:"claim_check,omitempty"`
}

type ClaimCheckSpec struct {
	// The object storage: `s3` (AWS and S3-compatible stores). Its options go
	// under its name, as in the Object Storage Sink.
	Driver string `json:"driver" validate:"required"`
	// CEL expressions per signal that return the key prefix of each record's
	// object, e.g. a tenant. Only signals with an expression go through the claim
	// check; the others stay in the message.
	Key ClaimKeySpec `json:"key" validate:"required"`
	// Bodies up to this size in bytes stay in the message; 0 stores every body.
	// A body larger than the broker's limit is always stored.
	ThresholdBytes int `json:"threshold_bytes,omitempty" validate:"min=0" default:"0"`
	// Timeout for each upload as a Go duration. Use 0s for no timeout.
	Timeout string `json:"timeout,omitempty" default:"5s"`
}

type ClaimKeySpec struct {
	// CEL expression returning the key prefix of a log record's object.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the key prefix of a metric data point's object.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the key prefix of a span's object.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}

// DestinationSpec holds a CEL expression per signal; signals without one are
// not sent.
type DestinationSpec struct {
	// CEL expression returning the destination of a log record, e.g. the NATS
	// subject.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the destination of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the destination of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}

// PartitionSpec spreads records over Count partitions by the key the
// expression of their signal returns. The destination expressions read the
// partition as the variable `partition`.
type PartitionSpec struct {
	// Number of partitions, from 1 to 1024.
	Count int `json:"count" validate:"required,min=1,max=1024"`
	// CEL expression returning the key of a log record, with `destination.logs`.
	// It has the same variables as the destination expression, without
	// `partition`.
	Logs string `json:"logs,omitempty"`
	// CEL expression returning the key of a metric data point, with
	// `destination.metrics`.
	Metrics string `json:"metrics,omitempty"`
	// CEL expression returning the key of a span, with `destination.traces`.
	Traces string `json:"traces,omitempty"`
}
