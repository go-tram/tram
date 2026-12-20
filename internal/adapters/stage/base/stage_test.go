// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package base_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/stage/base"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/benchcpu"
)

type noopSubscriber struct{}

func (noopSubscriber) Name() string                                { return "noop" }
func (noopSubscriber) From() string                                { return "stage" }
func (noopSubscriber) Stop() error                                 { return nil }
func (noopSubscriber) Notify(context.Context, *domain.Event) error { return nil }

func BenchmarkNotifySubscribers(b *testing.B) {
	event := &domain.Event{}
	ctx := context.WithValue(context.Background(), domain.ContextKeyPath, "source")

	for _, children := range []int{1, 2, 8} {
		stage, err := base.New[struct{}]("stage", "source", nil, validator.New())
		if err != nil {
			b.Fatal(err)
		}
		for range children {
			_ = stage.Subscribe(noopSubscriber{})
		}

		b.Run(fmt.Sprintf("children=%d", children), func(b *testing.B) {
			b.ReportAllocs()
			cpu := benchcpu.Start()
			for b.Loop() {
				_ = stage.NotifySubscribers(ctx, event)
			}
			cpu.Report(b)
		})
	}
}

// blockingSubscriber holds every event until release is closed.
type blockingSubscriber struct {
	noopSubscriber

	entered chan struct{}
	release chan struct{}
}

func (s blockingSubscriber) Notify(context.Context, *domain.Event) error {
	close(s.entered)
	<-s.release
	return nil
}

// A stage that sends on its own, like a batch on its timer, may be
// delivering while the core rewires it: SetSubscribers waits for that
// delivery, so the replaced subscriber gets nothing once it returned.
func TestSetSubscribersWaitsForDeliveriesInFlight(t *testing.T) {
	t.Parallel()

	stage, err := base.New[struct{}]("stage", "source", nil, validator.New())
	require.NoError(t, err)
	old := blockingSubscriber{entered: make(chan struct{}), release: make(chan struct{})}
	require.NoError(t, stage.Subscribe(old))

	delivered := make(chan error, 1)
	go func() { delivered <- stage.NotifySubscribers(t.Context(), &domain.Event{}) }()
	<-old.entered

	swapped := make(chan struct{})
	go func() {
		stage.SetSubscribers([]domain.Subscriber{noopSubscriber{}})
		close(swapped)
	}()
	select {
	case <-swapped:
		t.Fatal("SetSubscribers returned while the old subscriber still had an event")
	case <-time.After(50 * time.Millisecond):
	}

	close(old.release)
	require.NoError(t, <-delivered)
	select {
	case <-swapped:
	case <-time.After(5 * time.Second):
		t.Fatal("SetSubscribers did not return after the delivery")
	}
}
