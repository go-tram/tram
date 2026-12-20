// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"log/slog"
	"time"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/core/domain"
)

// NewWithClock is New with the clock the counters read, for tests of the
// idle TTL.
func NewWithClock(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	line string,
	now func() time.Time,
) (*Sequence, error) {
	return newSequence(stage, validator, logger, provider, domain.LineContext{Name: line}, now)
}

// SetMarkerBatchBytes sets the most bytes of an event of markers sent
// together after a failure, below the validated minimum. Call it before the
// marker that fails is queued.
func (s *Sequence) SetMarkerBatchBytes(n int) { s.markers.batchBytes = n }

// SetMarkerQueueBytes sets the most bytes of markers waiting, below the
// validated minimum. Call it from the goroutine that queues the markers.
func (s *Sequence) SetMarkerQueueBytes(n int) { s.markers.queueBytes = n }

// WaitingMarkerBytes returns the encoded size of the markers waiting.
func (s *Sequence) WaitingMarkerBytes() int64 { return s.markers.bytes.Load() }

// SetMarkerBackoff sets the wait between attempts to send a marker, and its
// upper bound. Call it before the first marker is queued.

func (s *Sequence) SetMarkerBackoff(d time.Duration) {
	s.markers.backoff = d
	s.markers.maxBackoff = d
}
