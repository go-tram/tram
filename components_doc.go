// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package tools

import _ "embed"

// ComponentsMarkdown is COMPONENTS.md, the reference of the components. The
// UI of the manager shows the fields of each component from it.
//
//go:embed COMPONENTS.md
var ComponentsMarkdown string
