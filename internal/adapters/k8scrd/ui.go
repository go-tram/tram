// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd

import "github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"

// The web UI of `tram dispatch`; see package ui.
type (
	// UIOptions configure the web UI.
	UIOptions = ui.Options
	// UIChecks are the checks of line specs the binary brings along.
	UIChecks = ui.Checks
	// UITestResult is the outcome of one test case.
	UITestResult = ui.TestResult
	// UIComponent is an entry of the component catalog.
	UIComponent = ui.Component
	// UIFieldDoc documents a field of a component's spec.
	UIFieldDoc = ui.FieldDoc
	// UIMetricGroupDoc describes a group of a component's own metrics.
	UIMetricGroupDoc = ui.MetricGroupDoc
	// UIAuthMode is how the UI's users are authenticated.
	UIAuthMode = ui.AuthMode
)

const (
	// UIAuthProxy trusts the identity headers of the oauth2-proxy in front.
	UIAuthProxy = ui.AuthProxy
	// UIAuthNone uses the dispatcher's credentials, on a loopback address only.
	UIAuthNone = ui.AuthNone
)
