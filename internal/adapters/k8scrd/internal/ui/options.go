// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package ui serves the web UI of `tram dispatch`: Depots and Lines, their
// status, editing them as resources, validating and testing lines, and
// tapping running lines.
//
// The UI never writes to TRAM instances directly: changes go to the Depot
// and Line resources, as the operator restores lines changed elsewhere.
// Every request to the Kubernetes API impersonates the signed-in user, so
// the cluster's RBAC decides what a user may see and change, not the
// dispatcher's own role.
package ui

import (
	"context"
	"encoding/json"
	"errors"
	"net"

	"github.com/go-tram/tram/internal/core/domain"
)

// AuthMode is how the UI's users are authenticated.
type AuthMode string

const (
	// AuthProxy trusts the identity headers of the proxy in front,
	// oauth2-proxy, and impersonates the user they name (ADR 0022). Only
	// allowed on a loopback address, which the sidecar shares.
	AuthProxy AuthMode = "proxy"
	// AuthNone has no sign-in: requests use the dispatcher's own credentials.
	// Only allowed on a loopback address, for development or behind
	// kubectl port-forward.
	AuthNone AuthMode = "none"
)

// Options configure the UI.
type Options struct {
	// Address the UI listens on, e.g. ":8443"; empty turns the UI off.
	Address string
	Auth    AuthMode
	Checks  Checks
}

// Checks are the checks of line specs the dispatcher's binary brings along;
// the UI knows no components itself.
type Checks struct {
	// Validate checks a line without running it, like tram validate.
	Validate func(domain.LineSpec) error
	// Test runs the test cases of a line, like tram test.
	Test func(context.Context, domain.LineSpec) ([]TestResult, error)
	// LineFile turns a line into a line file, like tram line get.
	LineFile func(domain.LineSpec) any
	// Components lists the sources, stages and sinks, like tram components.
	Components []Component
}

// TestResult is the outcome of one test case.
type TestResult struct {
	Name     string   `json:"name"`
	Passed   bool     `json:"passed"`
	Problems []string `json:"problems,omitempty"`
}

// Component is an entry of the component catalog.
type Component struct {
	Kind        string   `json:"kind"`
	Type        string   `json:"type"`
	Drivers     []string `json:"drivers,omitempty"`
	Description string   `json:"description"`
	// Example is the spec the line builder starts the component with.
	Example map[string]any `json:"example,omitempty"`
	// DriverOptions are, per driver, the options the line builder puts
	// under the driver's name when the user picks it.
	DriverOptions map[string]map[string]any `json:"driverOptions,omitempty"`
	// Fields document the spec, DriverFields the options of each driver, as
	// COMPONENTS.md has them.
	Fields       []FieldDoc            `json:"fields,omitempty"`
	DriverFields map[string][]FieldDoc `json:"driverFields,omitempty"`
	// Schema is the JSON Schema of the spec, with the options of every
	// driver, for completion and validation in the editors.
	Schema json.RawMessage `json:"schema,omitempty"`
	// MetricGroups are the groups of the component's own metrics, which the
	// metrics of its node turn on or off.
	MetricGroups []MetricGroupDoc `json:"metricGroups,omitempty"`
}

// MetricGroupDoc describes a group of a component's own metrics.
type MetricGroupDoc struct {
	Name        string `json:"name"`
	Default     bool   `json:"default"`
	Description string `json:"description"`
	// Requires is the spec field the group needs, e.g. claim_check.
	Requires string `json:"requires,omitempty"`
}

// FieldDoc documents a field of a component's spec.
type FieldDoc struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Required    string `json:"required,omitempty"`
	Default     string `json:"default,omitempty"`
	Description string `json:"description"`
}

var (
	// ErrNoAddress is returned when the UI has no address to listen on.
	ErrNoAddress = errors.New("the UI needs an address")
	// ErrAuthOpen is returned when an address on an interface would make the
	// identity headers or the dispatcher's credentials reachable to everyone.
	ErrAuthOpen = errors.New("--ui-auth=proxy and --ui-auth=none need a loopback address such as 127.0.0.1:8443")
	// ErrAuthGone is returned for the sign-in the UI no longer implements
	// itself (ADR 0022).
	ErrAuthGone = errors.New("--ui-auth=oidc is gone: run an oauth2-proxy in front and use --ui-auth=proxy")
	// ErrUnknownAuth is returned for a mode that does not exist.
	ErrUnknownAuth = errors.New("unknown UI auth mode")
)

// Validate checks the options before the dispatcher starts.
func (o Options) Validate() error {
	if o.Address == "" {
		return ErrNoAddress
	}
	switch o.Auth {
	case AuthNone, AuthProxy:
		// Only the proxy in front, or whoever port-forwards to the dispatcher,
		// may reach the UI: in proxy mode the headers name the user, in none
		// mode the dispatcher's own credentials are used.
		host, _, err := net.SplitHostPort(o.Address)
		if err != nil {
			return err
		}
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return ErrAuthOpen
		}
	case AuthMode("oidc"):
		return ErrAuthGone
	default:
		return ErrUnknownAuth
	}
	return nil
}
