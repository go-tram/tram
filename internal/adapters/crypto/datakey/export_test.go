// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package datakey

import (
	"context"
	"log/slog"
	"time"
)

// Exported for the tests, which run with a clock and limits of their own.

func NewRotatorAt(ctx context.Context, source Source, logger *slog.Logger, now func() time.Time) (*Rotator, error) {
	return newRotatorAt(ctx, source, logger, now)
}

const RetryInterval = retryInterval

func (r *Rotator) SetLimits(maxUses, hardUses uint64) { r.maxUses, r.hardUses = maxUses, hardUses }

func (c *Cache) SetLimit(limit int) { c.limit = limit }

func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.entries)
}
