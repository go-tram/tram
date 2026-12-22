// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package nats_test

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/broker"
	"github.com/go-tram/tram/internal/testutil/natstest"
)

// A consumer deleted from outside, e.g. by an operator, is created again,
// and the subscriber goes on receiving without a restart.
func TestSubscriberCreatesItsDeletedConsumerAgain(t *testing.T) {
	t.Parallel()
	url := natstest.Start(t)

	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	// With interest retention, an acknowledged message is gone, so the new
	// consumer does not deliver it again.
	_, err = js.CreateStream(t.Context(), jetstream.StreamConfig{
		Name: "orders", Subjects: []string{"orders.>"}, Retention: jetstream.InterestPolicy,
	})
	require.NoError(t, err)

	sub, err := newDriver().NewSubscriber(map[string]any{"url": url, "subject": "orders.>", "durable": "orders"},
		broker.SubscriberConfig{Name: "s", Capacity: 1}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { _ = sub.Close() })
	require.NoError(t, sub.Open(t.Context()))

	next := func(timeout time.Duration) (broker.Delivery, error) {
		ctx, cancel := context.WithTimeout(t.Context(), timeout)
		defer cancel()
		return sub.Next(ctx)
	}

	_, err = js.Publish(t.Context(), "orders.a", []byte("before"))
	require.NoError(t, err)
	d, err := next(5 * time.Second)
	require.NoError(t, err)
	assert.Equal(t, "before", string(d.Body()))
	require.NoError(t, d.Ack())

	require.NoError(t, js.DeleteConsumer(t.Context(), "orders", "orders"))

	// Next is waiting while the consumer is gone; the message published after
	// the deletion arrives once the consumer exists again.
	type result struct {
		d   broker.Delivery
		err error
	}
	got := make(chan result, 1)
	go func() {
		delivered, nextErr := next(20 * time.Second)
		got <- result{delivered, nextErr}
	}()
	require.Eventually(t, func() bool {
		_, consumerErr := js.Consumer(t.Context(), "orders", "orders")
		return consumerErr == nil
	}, 15*time.Second, 50*time.Millisecond, "the consumer is created again")

	_, err = js.Publish(t.Context(), "orders.a", []byte("after"))
	require.NoError(t, err)
	r := <-got
	require.NoError(t, r.err)
	assert.Equal(t, "after", string(r.d.Body()))
	require.NoError(t, r.d.Ack())
}
