// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker

// Spec is the spec of a broker source. The driver's options are under the
// driver's name, e.g. `nats: {url: ..., subject: ...}`, and are passed to the
// driver.
type Spec struct {
	// The broker: `nats` (NATS JetStream), `kafka` (Apache Kafka and compatible
	// brokers) or `amqp` (AMQP 1.0, e.g. ActiveMQ Artemis, RabbitMQ 4, Solace,
	// Azure Service Bus).
	Driver string `json:"driver" validate:"required"`
	// What every message holds: `logs`, `metrics` or `traces`. Messages name no
	// signal themselves, so a source reads one signal; read several with one
	// source each.
	Signal string `json:"signal" validate:"required,oneof=logs metrics traces"`
	// Number of messages processed concurrently (1-10000).
	Workers uint `json:"workers,omitempty" validate:"max=10000" default:"1"`

	// Reads the partition of a key from data a Broker Sink spread over partitions,
	// see its fields below.
	Partition *PartitionSpec `json:"partition,omitempty"`

	// Fetches the objects that claims of a Broker Sink's claim check point to.
	// Messages without a claim are read as before.
	ClaimCheck *ClaimCheckSpec `json:"claim_check,omitempty"`
}

type ClaimCheckSpec struct {
	// The object storage: `s3` (AWS and S3-compatible stores). Its options go
	// under its name, as in the Object Storage Sink, and name the bucket the sink
	// stores into.
	Driver string `json:"driver" validate:"required"`
	// Timeout for each fetch as a Go duration. Use 0s for no timeout.
	Timeout string `json:"timeout,omitempty" default:"5s"`
}

// PartitionSpec reads the partition of Key from data a broker sink spread
// over Count partitions: {partition} in the driver's options is replaced by
// the partition number.
type PartitionSpec struct {
	// Number of partitions, from 1 to 1024, as in the Broker Sink that wrote the
	// data.
	Count int `json:"count" validate:"required,min=1,max=1024"`
	// The key whose partition the source reads, e.g. a tenant. `{partition}` in
	// the options of the driver is replaced by its partition.
	Key string `json:"key" validate:"required"`
}
