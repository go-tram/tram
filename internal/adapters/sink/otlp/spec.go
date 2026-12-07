// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package otlp

type Spec struct {
	// OTLP HTTP endpoint URL (e.g., `"http://localhost:4318"`).
	URL string `json:"url,omitempty" validate:"required_without=URLExpression"`

	// Sends each entry to the URL a CEL expression returns, see Routing by URL.
	URLExpression *URLExpressionSpec `json:"url_expression,omitempty"`

	// HTTP headers to send with each request.
	Headers map[string]string `json:"headers,omitempty"`

	// HTTP request timeout as a Go duration (e.g., `"5s"`, `"30s"`).
	Timeout string `json:"timeout,omitempty" default:"10s"`

	// Allow connections to servers with invalid TLS certificates.
	Insecure bool `json:"insecure,omitempty" default:"false"`

	// What the sink does with a request larger than the limit: `reject` the event,
	// or `split` its entries over requests that fit, see Oversize. With `split`, a
	// `413` answer splits the request too.
	Oversize string `json:"oversize,omitempty" validate:"omitempty,oneof=reject split" default:"reject"`
	// Largest request body the sink sends, in bytes, e.g. the receiver's
	// `max_request_bytes`. Without it, only a `413` answer tells the limit.
	MaxPayloadBytes int `json:"max_payload_bytes,omitempty" validate:"omitempty,min=1024"`

	// Compresses every request body: `none`, `gzip` or `zstd`, sent as its
	// `Content-Encoding`, see Compression. `max_payload_bytes` counts the compressed
	// size.
	Compression string `json:"compression,omitempty" validate:"omitempty,oneof=none gzip zstd" default:"none"`
}

type URLExpressionSpec struct {
	// CEL expression returning the URL of a log record.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the URL of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the URL of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}
