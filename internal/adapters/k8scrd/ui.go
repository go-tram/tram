// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd

import "github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"

// The web UI of `tram manager`; see package ui.
type (
	// UIOptions configure the web UI.
	UIOptions = ui.Options
	// UIOIDCOptions configure the sign-in with an OpenID Connect provider.
	UIOIDCOptions = ui.OIDCOptions
	// UIChecks are the checks of stream specs the binary brings along.
	UIChecks = ui.Checks
	// UITestResult is the outcome of one test case.
	UITestResult = ui.TestResult
	// UIComponent is an entry of the component catalog.
	UIComponent = ui.Component
	// UIFieldDoc documents a field of a component's spec.
	UIFieldDoc = ui.FieldDoc
	// UIAuthMode is how users sign in.
	UIAuthMode = ui.AuthMode
)

const (
	// UIAuthOIDC signs users in with OIDC and impersonates them.
	UIAuthOIDC = ui.AuthOIDC
	// UIAuthNone uses the manager's credentials, on a loopback address only.
	UIAuthNone = ui.AuthNone
)
