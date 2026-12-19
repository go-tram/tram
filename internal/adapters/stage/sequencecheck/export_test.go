// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/core/domain"
)

// NewWithClock is New with the clock the stage reads and without its
// sweeper; tests sweep with Sweep.
func NewWithClock(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line string,
	now func() time.Time,
) (*Check, error) {
	return newCheck(stage, validator, logger, provider, domain.LineContext{Name: line}, now)
}

// Sweep settles what waited longer than the gap timeout.
func (c *Check) Sweep(ctx context.Context) { c.sweep(ctx) }

// SweepInterval is sweepInterval.
func SweepInterval(gapTimeout time.Duration) time.Duration { return sweepInterval(gapTimeout) }
