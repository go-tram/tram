// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package ui serves the web UI of `tram manager`: Engines and Streams, their
// status, editing them as resources, validating and testing streams, and
// tapping running streams.
//
// The UI never writes to TRAM instances directly: changes go to the Engine
// and Stream resources, as the operator restores streams changed elsewhere.
// Every request to the Kubernetes API impersonates the signed-in user, so
// the cluster's RBAC decides what a user may see and change, not the
// manager's own role.
package ui

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/go-tram/tram/internal/core/domain"
)

// AuthMode is how users sign in.
type AuthMode string

const (
	// AuthOIDC signs users in with an OpenID Connect provider and
	// impersonates them.
	AuthOIDC AuthMode = "oidc"
	// AuthNone has no sign-in: requests use the manager's own credentials.
	// Only allowed on a loopback address, for development or behind
	// kubectl port-forward.
	AuthNone AuthMode = "none"
)

// Options configure the UI.
type Options struct {
	// Address the UI listens on, e.g. ":8443"; empty turns the UI off.
	Address string
	Auth    AuthMode
	OIDC    OIDCOptions
	// SessionKey encrypts the session cookies. All replicas of the manager
	// need the same key; without one, a random key is made and sessions end
	// with the process.
	SessionKey []byte
	// SessionTTL is how long a sign-in lasts.
	SessionTTL time.Duration
	// Namespaces are offered when the user may not list namespaces, usually
	// the manager's --watch-namespace.
	Namespaces []string
	Checks     Checks
}

// OIDCOptions configure the sign-in with an OpenID Connect provider.
type OIDCOptions struct {
	IssuerURL    string
	ClientID     string
	ClientSecret string
	// RedirectURL is the callback of the UI, e.g.
	// https://tram.example.com/auth/callback.
	RedirectURL string
	Scopes      []string
	// UsernameClaim and GroupsClaim name the claims of the ID token that
	// become the impersonated user and groups.
	UsernameClaim string
	GroupsClaim   string
	// UsernamePrefix and GroupsPrefix are put in front of the names, to match
	// the --oidc-username-prefix and --oidc-groups-prefix of the API server.
	UsernamePrefix string
	GroupsPrefix   string
}

// Checks are the checks of stream specs the manager's binary brings along;
// the UI knows no components itself.
type Checks struct {
	// Validate checks a stream without running it, like tram validate.
	Validate func(domain.StreamSpec) error
	// Test runs the test cases of a stream, like tram test.
	Test func(context.Context, domain.StreamSpec) ([]TestResult, error)
	// StreamFile turns a stream into a stream file, like tram stream get.
	StreamFile func(domain.StreamSpec) any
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
	// Example is the spec the stream builder starts the component with.
	Example map[string]any `json:"example,omitempty"`
	// DriverOptions are, per driver, the options the stream builder puts
	// under the driver's name when the user picks it.
	DriverOptions map[string]map[string]any `json:"driverOptions,omitempty"`
	// Fields document the spec, DriverFields the options of each driver, as
	// COMPONENTS.md has them.
	Fields       []FieldDoc            `json:"fields,omitempty"`
	DriverFields map[string][]FieldDoc `json:"driverFields,omitempty"`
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
	ErrNoAddress      = errors.New("the UI needs an address")
	ErrAuthNoneOpen   = errors.New("--ui-auth=none needs a loopback address such as 127.0.0.1:8443")
	ErrOIDCIncomplete = errors.New("OIDC needs an issuer URL, a client ID and a redirect URL")
	ErrUnknownAuth    = errors.New("unknown UI auth mode")
)

// Validate checks the options before the manager starts.
func (o Options) Validate() error {
	if o.Address == "" {
		return ErrNoAddress
	}
	switch o.Auth {
	case AuthNone:
		host, _, err := net.SplitHostPort(o.Address)
		if err != nil {
			return err
		}
		ip := net.ParseIP(host)
		if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
			return ErrAuthNoneOpen
		}
	case AuthOIDC:
		if o.OIDC.IssuerURL == "" || o.OIDC.ClientID == "" || o.OIDC.RedirectURL == "" {
			return ErrOIDCIncomplete
		}
	default:
		return ErrUnknownAuth
	}
	return nil
}
