// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

// ConnectionSpec are the options both a publisher and a subscriber connect
// with.
type ConnectionSpec struct {
	// Broker URL, `amqp://host:5672` or `amqps://host:5671`.
	URL string `json:"url" validate:"required"`
	// User name for SASL PLAIN, together with `password`; without both, the
	// connection uses SASL ANONYMOUS. In a `Stream` resource, take it from a
	// secret with `valueFrom.secretKeyRef`.
	Username string `json:"username,omitempty" validate:"required_with=Password"`
	// Password for SASL PLAIN, together with `username`. In a `Stream` resource,
	// take it from a secret with `valueFrom.secretKeyRef`.
	Password string `json:"password,omitempty" validate:"required_with=Username"`
	// Skip the verification of the broker's certificate with `amqps`, for tests
	// only.
	InsecureSkipVerify bool `json:"insecure_skip_verify,omitempty" default:"false"`
}

// PublisherSpec are the options of a broker sink with driver amqp.
type PublisherSpec struct {
	ConnectionSpec

	// Largest message sent; a larger one rejects the event.
	MaxMessageBytes int `json:"max_message_bytes,omitempty" validate:"omitempty,min=1" default:"only the limit the broker announces per address"`
	// Send every message on one anonymous sender link.
	AnonymousRelay bool `json:"anonymous_relay,omitempty" default:"false"`
}

// SubscriberSpec are the options of a broker source with driver amqp. The
// address has to exist, unless the broker creates addresses on demand.
type SubscriberSpec struct {
	ConnectionSpec

	// Address to read, e.g. a queue. Its form depends on the broker: a queue name
	// on ActiveMQ Artemis and Solace, `/queues/<name>` on RabbitMQ 4.
	Address string `json:"address" validate:"required"`
}
