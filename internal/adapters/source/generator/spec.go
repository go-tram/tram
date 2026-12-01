// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package generator

type Spec struct {
	// Time interval between events (e.g., `"5s"`, `"1m"`).
	Interval string `json:"interval" validate:"required"`
}
