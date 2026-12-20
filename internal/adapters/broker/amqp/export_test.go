// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"time"

	"github.com/go-playground/validator/v10"
)

// NewWithTimeouts makes a driver with shorter connect and send timeouts and
// time a session stays down after a failed attempt, for tests of outages.
func NewWithTimeouts(v *validator.Validate, connect, send, down time.Duration) *Driver {
	d := New(v)
	d.timing = timing{connect: connect, send: send, minDown: down, maxDown: down, reopenWait: reopenWait}
	return d
}
