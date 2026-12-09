// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap

import "errors"

var (
	// ErrInvalidReadyTimeout is a ready_timeout that is no positive duration.
	ErrInvalidReadyTimeout = errors.New("invalid ready_timeout")
	// ErrTableNotReady is a table whose first copy was not complete within
	// ready_timeout. The event that waited for it can be retried.
	ErrTableNotReady = errors.New("the table of the value map is not ready")
	// ErrStopped is a stage that was stopped while waiting for its table.
	ErrStopped = errors.New("the value map stage was stopped")
)
