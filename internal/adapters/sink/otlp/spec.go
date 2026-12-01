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
}

type URLExpressionSpec struct {
	// CEL expression returning the URL of a log record.
	Logs string `json:"logs,omitempty" validate:"required_without_all=Metrics Traces"`
	// CEL expression returning the URL of a metric data point.
	Metrics string `json:"metrics,omitempty" validate:"required_without_all=Logs Traces"`
	// CEL expression returning the URL of a span.
	Traces string `json:"traces,omitempty" validate:"required_without_all=Logs Metrics"`
}
