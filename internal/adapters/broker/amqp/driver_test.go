// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/broker"
	amqpdriver "github.com/go-tram/tram/internal/adapters/broker/amqp"
	"github.com/go-tram/tram/internal/adapters/broker/brokertest"
	"github.com/go-tram/tram/internal/testutil/amqptest"
	"github.com/go-tram/tram/internal/testutil/tcpproxy"
)

const unreachableURL = "amqp://127.0.0.1:1"

func newDriver() *amqpdriver.Driver {
	return amqpdriver.New(validator.New(validator.WithRequiredStructEnabled()))
}

func TestConformance(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	var n atomic.Int64
	brokertest.Run(t, brokertest.Harness{
		Driver: newDriver(),
		Setup: func(t *testing.T) brokertest.Setup {
			t.Helper()
			// Queues come from outside TRAM.
			address := fmt.Sprintf("conformance.%d", n.Add(1))
			b.CreateQueue(t, address)
			return brokertest.Setup{
				Destination: address,
				Publisher:   map[string]any{"url": b.URL, "max_message_bytes": float64(64 << 10)},
				Subscriber:  map[string]any{"url": b.URL, "address": address},
			}
		},
		InvalidDestinations: []string{"", "a b", "a\tb", "a\nb"},
	})
}

func TestConformanceAnonymousRelay(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	var n atomic.Int64
	brokertest.Run(t, brokertest.Harness{
		Driver: newDriver(),
		Setup: func(t *testing.T) brokertest.Setup {
			t.Helper()
			address := fmt.Sprintf("relay.%d", n.Add(1))
			b.CreateQueue(t, address)
			return brokertest.Setup{
				Destination: address,
				Publisher: map[string]any{
					"url":               b.URL,
					"max_message_bytes": float64(64 << 10),
					"anonymous_relay":   true,
				},
				Subscriber: map[string]any{"url": b.URL, "address": address},
			}
		},
		InvalidDestinations: []string{"", "a b", "a\tb", "a\nb"},
	})
}

func TestAnonymousRelayRoutesToMultipleDestinations(t *testing.T) {
	t.Parallel()
	b := amqptest.Start(t)

	addresses := []string{"relay.multi.a", "relay.multi.b", "relay.multi.c"}
	for _, addr := range addresses {
		b.CreateQueue(t, addr)
	}

	d := newDriver()
	discard := slog.New(slog.DiscardHandler)
	pub, err := d.NewPublisher(
		map[string]any{"url": b.URL, "anonymous_relay": true},
		broker.PublisherConfig{Name: "relay-multi", MaxPending: 8},
		discard,
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close() })

	subs := make(map[string]broker.Subscriber, len(addresses))
	for _, addr := range addresses {
		sub, subErr := d.NewSubscriber(
			map[string]any{"url": b.URL, "address": addr},
			broker.SubscriberConfig{Name: "sub-" + addr, Capacity: 1},
			discard,
		)
		require.NoError(t, subErr)
		require.NoError(t, sub.Open(t.Context()))
		t.Cleanup(func() { _ = sub.Close() })
		subs[addr] = sub
	}

	acks := make([]broker.Ack, 0, len(addresses))
	for _, addr := range addresses {
		ack, pubErr := pub.Publish(t.Context(), broker.Message{Destination: addr, Body: []byte("for-" + addr)})
		require.NoError(t, pubErr)
		acks = append(acks, ack)
	}
	for _, ack := range acks {
		require.NoError(t, ack.Wait(t.Context()))
	}

	for _, addr := range addresses {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		delivery, nextErr := subs[addr].Next(ctx)
		cancel()
		require.NoError(t, nextErr)
		assert.Equal(t, "for-"+addr, string(delivery.Body()))
		require.NoError(t, delivery.Ack())
	}
}

func TestOptionsAreValidated(t *testing.T) {
	t.Parallel()

	d := newDriver()
	discard := slog.New(slog.DiscardHandler)
	tests := []struct {
		name string
		run  func() error
	}{
		{"publisher without url", func() error {
			_, err := d.NewPublisher(map[string]any{}, broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with a username but no password", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "username": "u"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with an unknown field", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "address": "a"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"publisher with non-bool anonymous_relay", func() error {
			_, err := d.NewPublisher(map[string]any{"url": unreachableURL, "anonymous_relay": "yes"},
				broker.PublisherConfig{Name: "p", MaxPending: 1}, discard)
			return err
		}},
		{"subscriber without address", func() error {
			_, err := d.NewSubscriber(map[string]any{"url": unreachableURL},
				broker.SubscriberConfig{Name: "s", Capacity: 1}, discard)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorContains(t, tt.run(), "amqp options")
		})
	}
}

// go-amqp does not reconnect by itself; the driver does. A publisher and a
// subscriber work again after the broker was unreachable.
func TestReconnectsAfterAnOutage(t *testing.T) {
	t.Parallel()

	modes := []struct {
		name           string
		anonymousRelay bool
	}{
		{"per-address", false},
		{"anonymous-relay", true},
	}

	b := amqptest.Start(t)
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			queue := "outage." + mode.name
			b.CreateQueue(t, queue)
			p := tcpproxy.New(t, strings.TrimPrefix(b.URL, "amqp://"))
			url := "amqp://" + p.Addr()
			discard := slog.New(slog.DiscardHandler)
			d := newDriver()

			pub, err := d.NewPublisher(
				map[string]any{"url": url, "anonymous_relay": mode.anonymousRelay},
				broker.PublisherConfig{Name: "p-" + mode.name, MaxPending: 4},
				discard,
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = pub.Close() })
			sub, err := d.NewSubscriber(map[string]any{"url": url, "address": queue},
				broker.SubscriberConfig{Name: "s-" + mode.name, Capacity: 1}, discard)
			require.NoError(t, err)
			t.Cleanup(func() { _ = sub.Close() })
			require.NoError(t, sub.Open(t.Context()))

			publish := func(body string) error {
				ack, publishErr := pub.Publish(t.Context(), broker.Message{Destination: queue, Body: []byte(body)})
				if publishErr != nil {
					return publishErr
				}
				return ack.Wait(t.Context())
			}
			receive := func() string {
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				delivery, nextErr := sub.Next(ctx)
				require.NoError(t, nextErr)
				require.NoError(t, delivery.Ack())
				return string(delivery.Body())
			}

			require.NoError(t, publish("before"))
			assert.Equal(t, "before", receive())

			p.Cut()
			require.Eventually(t, func() bool { return publish("lost") != nil }, 10*time.Second, 50*time.Millisecond,
				"publishing fails while the broker is unreachable")

			p.Restore()
			require.Eventually(t, func() bool { return publish("after") == nil }, 20*time.Second, 100*time.Millisecond,
				"the publisher connects again")
			// Delivery is at least once: the ack of "before" may not have reached the
			// broker before the cut, and "lost" may have been stored although its
			// publish failed, so both can arrive again before "after".
			for body := receive(); body != "after"; body = receive() {
				require.Contains(t, []string{"before", "lost"}, body, "the subscriber connects again")
			}
		})
	}
}

// A network partition leaves the connection open but silent: without failing
// fast, every publish held its message for a connect or send timeout, and a
// hub ran out of memory while the broker was unreachable.
func TestFailsFastWhileTheBrokerIsPartitioned(t *testing.T) {
	t.Parallel()
	d := amqpdriver.NewWithTimeouts(
		validator.New(validator.WithRequiredStructEnabled()),
		time.Second,
		time.Second,
		2*time.Second,
	)

	b := amqptest.Start(t)
	queue := "partition"
	b.CreateQueue(t, queue)
	p := tcpproxy.New(t, strings.TrimPrefix(b.URL, "amqp://"))
	pub, err := d.NewPublisher(
		map[string]any{"url": "amqp://" + p.Addr()},
		broker.PublisherConfig{Name: "partition", MaxPending: 64},
		slog.New(slog.DiscardHandler),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close() })

	publish := func(ctx context.Context) error {
		ack, publishErr := pub.Publish(ctx, broker.Message{Destination: queue, Body: []byte("x")})
		if publishErr != nil {
			return publishErr
		}
		return ack.Wait(ctx)
	}
	require.NoError(t, publish(t.Context()))

	p.Blackhole()
	// The first sends wait out the send timeout on the silent connection,
	// which then is given up; the attempt to open a new one is waited for
	// briefly, and once it failed, publishing fails at once.
	require.Eventually(t, func() bool {
		start := time.Now()
		return errors.Is(publish(t.Context()), broker.ErrUnavailable) && time.Since(start) < 50*time.Millisecond
	}, 10*time.Second, 10*time.Millisecond, "publishing fails fast with ErrUnavailable")

	// While the broker stays unreachable, every publish fails at once, also
	// many at the same time, instead of each waiting for a timeout.
	start := time.Now()
	var wg sync.WaitGroup
	var unavailable atomic.Int64
	for range 200 {
		wg.Go(func() {
			if errors.Is(publish(t.Context()), broker.ErrUnavailable) {
				unavailable.Add(1)
			}
		})
	}
	wg.Wait()
	assert.Less(t, time.Since(start), 300*time.Millisecond, "200 publishes fail fast")
	assert.EqualValues(t, 200, unavailable.Load())

	p.Restore()
	require.Eventually(t, func() bool { return publish(t.Context()) == nil }, 15*time.Second, 100*time.Millisecond,
		"the publisher connects again once the partition ends")
}

// A caller waits for the first connection only as long as its context allows,
// and not behind other callers.
func TestConnectingRespectsTheCallersContext(t *testing.T) {
	t.Parallel()
	d := amqpdriver.NewWithTimeouts(
		validator.New(validator.WithRequiredStructEnabled()),
		5*time.Second,
		5*time.Second,
		time.Second,
	)

	p := tcpproxy.New(t, "127.0.0.1:1")
	p.Blackhole()
	pub, err := d.NewPublisher(
		map[string]any{"url": "amqp://" + p.Addr()},
		broker.PublisherConfig{Name: "context", MaxPending: 64},
		slog.New(slog.DiscardHandler),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pub.Close() })

	start := time.Now()
	var wg sync.WaitGroup
	for range 50 {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			_, publishErr := pub.Publish(ctx, broker.Message{Destination: "q", Body: []byte("x")})
			assert.ErrorIs(t, publishErr, context.DeadlineExceeded)
		})
	}
	wg.Wait()
	assert.Less(t, time.Since(start), time.Second, "no caller waits for the 5s connect timeout")
}
