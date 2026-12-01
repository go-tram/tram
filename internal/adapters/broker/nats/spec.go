// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package nats

// PublisherSpec are the options of a broker sink with driver nats.
type PublisherSpec struct {
	// NATS server URL, e.g. `nats://localhost:4222`.
	URL string `json:"url" validate:"required"`
}

// SubscriberSpec are the options of a broker source with driver nats. The
// stream has to exist; TRAM creates or updates only the consumer.
type SubscriberSpec struct {
	// NATS server URL, e.g. `nats://localhost:4222`.
	URL string `json:"url" validate:"required"`
	// Subject filter of the consumer; wildcards like `logs.*` are allowed.
	Subject string `json:"subject" validate:"required"`
	// Stream that holds `subject`. Without it, the stream is looked up by
	// `subject` when the source starts.
	Stream string `json:"stream,omitempty"`
	// Name of a durable consumer. Without it, a temporary consumer is created
	// whenever the source is created.
	Durable string `json:"durable,omitempty"`
}
