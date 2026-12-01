// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package delay

type Spec struct {
	// Duration to hold each event back (e.g., `"100ms"`, `"1s"`, `"5m"`).
	Delay string `json:"delay" validate:"required"`
}
