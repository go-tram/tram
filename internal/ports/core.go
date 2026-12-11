// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ports

import (
	"context"

	"github.com/go-tram/tram/internal/core/domain"
)

type Core interface {
	UpsertLine(ctx context.Context, line domain.LineSpec) (*domain.LineSpec, error)
	// UpsertResolvedLine runs resolved, which holds values like secrets that
	// line only refers to, and shows only line.
	UpsertResolvedLine(ctx context.Context, line, resolved domain.LineSpec) (*domain.LineSpec, error)
	// PlanLine validates line and resolved like an upsert and reports what
	// applying them would do, without changing the running line.
	PlanLine(ctx context.Context, line, resolved domain.LineSpec) (*domain.LinePlan, error)
	DeleteLine(ctx context.Context, name string) error
	GetLine(ctx context.Context, name string) (*domain.LineSpec, error)
	GetLines(ctx context.Context) ([]domain.LineSpec, error)
	Watch(ctx context.Context, ch chan domain.LineSpecWatchEvent) error
}

// Tapper taps running lines: it hands out copies of the events passing
// their components, without changing or slowing down the lines.
type Tapper interface {
	// Tap taps the running line name until ctx ends, the line is deleted,
	// or the tapped component is removed from it.
	Tap(ctx context.Context, name string, opts domain.TapOptions) (Tap, error)
}

// Tap is a tap of a running line.
type Tap interface {
	// Next returns the next event of the tap. It returns
	// domain.ErrLineNotFound once the line is deleted,
	// domain.ErrComponentNotFound once the tapped component is removed,
	// domain.ErrCoreClosed once the core is closed, and the error of ctx or
	// of the context of the tap once one of them ends.
	Next(ctx context.Context) (domain.TapEvent, error)
}
