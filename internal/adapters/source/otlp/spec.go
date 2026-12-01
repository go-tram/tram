// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package otlp

// Spec configures an OTLP source. It listens for OTLP/HTTP on HTTPPort, for
// OTLP/gRPC on GRPCPort, or for both; at least one port is required.
type Spec struct {
	// Port for OTLP/HTTP, on all network interfaces; usually `4318`.
	HTTPPort int `json:"http_port,omitempty" validate:"required_without=GRPCPort,omitempty,min=1,max=65535"`
	// Port for OTLP/gRPC, on all network interfaces; usually `4317`. Must differ
	// from `http_port`.
	GRPCPort int `json:"grpc_port,omitempty" validate:"required_without=HTTPPort,omitempty,min=1,max=65535,nefield=HTTPPort"`
	// Maximum time to pass a request on to the stages and sinks, as a Go duration.
	// A request that takes longer is cancelled and answered with `503`, which
	// clients retry.
	DeliveryTimeout string `json:"delivery_timeout,omitempty" default:"8s"`
	// How long clients should wait before retrying a `503`, as a Go duration. Sent
	// as the `Retry-After` header in whole seconds, rounded up.
	RetryAfter string `json:"retry_after,omitempty" default:"5s"`
	// Request headers to copy into resource attributes, as header name → attribute
	// key, e.g. `{"X-Tram-Router": "tram.router.id"}`. Over gRPC, the metadata of
	// the same name. See below.
	HeaderAttributes map[string]string `json:"header_attributes,omitempty"`
	// Largest request accepted, in bytes, from 1024 to 1073741824 (1 GiB). Applies
	// to the body as sent and after decompression; larger requests are refused
	// with `413` (`ResourceExhausted` over gRPC) before they are decoded. See
	// below.
	MaxRequestBytes int `json:"max_request_bytes,omitempty" validate:"omitempty,min=1024,max=1073741824" default:"20971520 (20 MiB)"`
}
