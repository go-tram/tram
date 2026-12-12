// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package delay_test

import (
	"context"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"log/slog"

	"github.com/go-tram/tram/internal/adapters/stage/delay"
	"github.com/go-tram/tram/internal/core/domain"
)

// subscriber records the events a stage forwards to it.
type subscriber struct {
	from   string
	events []*domain.Event
}

func (s *subscriber) Name() string { return "collector" }
func (s *subscriber) From() string { return s.from }
func (s *subscriber) Stop() error  { return nil }
func (s *subscriber) Notify(_ context.Context, event *domain.Event) error {
	s.events = append(s.events, event)
	return nil
}

func TestNotifyReturnsEarly(t *testing.T) {
	t.Parallel()

	logger := slog.Default()

	cases := []struct {
		name      string
		interrupt func(d *delay.Delay, cancel context.CancelFunc)
		expected  error
	}{
		{
			name:      "context cancelled",
			interrupt: func(_ *delay.Delay, cancel context.CancelFunc) { cancel() },
			expected:  context.Canceled,
		},
		{
			name:      "stage stopped",
			interrupt: func(d *delay.Delay, _ context.CancelFunc) { _ = d.Stop() },
			expected:  delay.ErrDelayStopped,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			d, err := delay.New(
				domain.StageSpec{Name: "delay", Spec: map[string]any{"delay": "1h"}},
				validator.New(),
				logger,
			)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			done := make(chan error, 1)
			go func() { done <- d.Notify(ctx, &domain.Event{}) }()
			c.interrupt(d, cancel)

			select {
			case notifyErr := <-done:
				require.ErrorIs(t, notifyErr, c.expected)
			case <-time.After(time.Second):
				t.Fatal("Notify did not return")
			}
		})
	}
}

func TestNotifyForwardsAfterTheDelay(t *testing.T) {
	t.Parallel()

	d, err := delay.New(domain.StageSpec{Name: "delay", Spec: map[string]any{"delay": "20ms"}},
		validator.New(), slog.Default())
	require.NoError(t, err)

	sub := &subscriber{from: "delay"}
	require.NoError(t, d.Subscribe(sub))

	start := time.Now()
	require.NoError(t, d.Notify(t.Context(), &domain.Event{}))

	assert.GreaterOrEqual(t, time.Since(start), 20*time.Millisecond, "the event was held")
	require.Len(t, sub.events, 1, "the event is forwarded to the subscriber")
}

func TestStopIsIdempotent(t *testing.T) {
	t.Parallel()

	logger := slog.Default()
	d, err := delay.New(domain.StageSpec{Name: "delay", Spec: map[string]any{"delay": "1h"}}, validator.New(), logger)
	require.NoError(t, err)

	assert.NoError(t, d.Stop())
	assert.NoError(t, d.Stop())
}

func TestMaxHold(t *testing.T) {
	t.Parallel()

	logger := slog.Default()
	d, err := delay.New(domain.StageSpec{Name: "delay", Spec: map[string]any{"delay": "3s"}}, validator.New(), logger)
	require.NoError(t, err)
	assert.Equal(t, 3*time.Second, d.MaxHold(), "every event is held for the delay")
}
