// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/Azure/go-amqp"

	"github.com/go-tram/tram/internal/adapters/broker"
)

const (
	// How long the broker may take to settle a message, like the publish
	// timeout of the NATS driver.
	sendTimeout = 10 * time.Second
	// How long Close waits for messages in flight.
	closeTimeout = 10 * time.Second
)

// publisher sends each message on the sender link of its address, or on one
// anonymous relay link when anonymousRelay is set. A send waits for the
// broker's disposition, so the window runs sends concurrently: up to
// MaxPending at once, and Publish waits for a free slot.
type publisher struct {
	session        *session
	maxBytes       int
	anonymousRelay bool
	slots          chan struct{}
	sendTimeout    time.Duration
	wg             sync.WaitGroup

	mu      sync.Mutex
	senders map[string]sender
}

// sender is a link of one session generation.
type sender struct {
	link       *amqp.Sender
	generation int
}

func newPublisher(spec *PublisherSpec, cfg broker.PublisherConfig, logger *slog.Logger, t timing) *publisher {
	return &publisher{
		session:        newSession(spec.ConnectionSpec, cfg.Name, logger, t),
		maxBytes:       spec.MaxMessageBytes,
		anonymousRelay: spec.AnonymousRelay,
		slots:          make(chan struct{}, cfg.MaxPending),
		sendTimeout:    t.send,
		senders:        map[string]sender{},
	}
}

// CheckDestination refuses only what no broker accepts: address formats
// differ between brokers, and the broker refuses the rest when the link is
// attached or the message is settled.
func (p *publisher) CheckDestination(address string) error {
	if address == "" {
		return fmt.Errorf("%w: empty address", broker.ErrInvalidDestination)
	}
	if strings.IndexFunc(address, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("%w: address %q contains whitespace", broker.ErrInvalidDestination, address)
	}
	return nil
}

func (p *publisher) MaxMessageSize() int {
	return p.maxBytes
}

func (p *publisher) Publish(ctx context.Context, m broker.Message) (broker.Ack, error) {
	if p.maxBytes > 0 && len(m.Body) > p.maxBytes {
		return nil, fmt.Errorf("%w: %d bytes to %s, the limit is %d", broker.ErrMessageTooLarge,
			len(m.Body), m.Destination, p.maxBytes)
	}
	select {
	case p.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	target := p.linkTarget(m.Destination)
	s, err := p.sender(ctx, target)
	if err != nil {
		<-p.slots
		return nil, err
	}
	if limit := s.link.MaxMessageSize(); limit > 0 && uint64(len(m.Body)) > limit {
		<-p.slots
		return nil, fmt.Errorf("%w: %d bytes to %s, the broker accepts %d", broker.ErrMessageTooLarge,
			len(m.Body), m.Destination, limit)
	}

	done := make(chan error, 1)
	p.wg.Go(func() {
		defer func() { <-p.slots }()
		sendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.sendTimeout)
		defer cancel()
		sendErr := s.link.Send(sendCtx, p.message(m), nil)
		if sendErr != nil {
			p.drop(target, s, sendErr)
		}
		done <- sendErr
	})
	return ack(done), nil
}

// linkTarget returns the AMQP link target address: empty for the shared
// anonymous relay link, or destination when attaching one link per address.
func (p *publisher) linkTarget(destination string) string {
	if p.anonymousRelay {
		return ""
	}
	return destination
}

// message builds the AMQP message for m, setting the `to` property when
// publishing through an anonymous relay link.
func (p *publisher) message(m broker.Message) *amqp.Message {
	msg := amqp.NewMessage(m.Body)
	if p.anonymousRelay {
		dest := m.Destination
		msg.Properties = &amqp.MessageProperties{To: &dest}
	}
	return msg
}

// sender returns the sender link of target, attaching one if there is none for
// the current session. An empty target attaches an anonymous relay link. The
// lock is not held while attaching, so a broker that does not answer holds
// up only the callers that need the new link, each for as long as its
// context allows.
func (p *publisher) sender(ctx context.Context, target string) (sender, error) {
	sess, generation, err := p.session.get(ctx)
	if err != nil {
		return sender{}, err
	}
	p.mu.Lock()
	s, ok := p.senders[target]
	p.mu.Unlock()
	if ok && s.generation == generation {
		return s, nil
	}
	attachCtx, cancel := context.WithTimeout(ctx, p.session.timing.connect)
	defer cancel()
	link, err := sess.NewSender(attachCtx, target, nil)
	if err != nil {
		p.session.fail(generation, err)
		if target == "" {
			return sender{}, fmt.Errorf("failed to attach anonymous relay sender: %w", err)
		}
		return sender{}, fmt.Errorf("failed to attach to address %s: %w", target, err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if current, found := p.senders[target]; found && current.generation == generation {
		// Attached by another caller meanwhile: use that one, and close
		// this one without making the caller wait for the broker.
		//nolint:gosec // Closing outlives the caller's context on purpose.
		go func() { _ = link.Close(context.Background()) }()
		return current, nil
	}
	s = sender{link: link, generation: generation}
	p.senders[target] = s
	return s, nil
}

// drop forgets the link of target after a failed send, so the next message
// attaches a new one, and the session if the failure ended it.
func (p *publisher) drop(target string, s sender, err error) {
	if errors.Is(err, context.DeadlineExceeded) {
		// The broker did not settle the message in time: the connection
		// may be cut without either side knowing, as in a network
		// partition. Open a new one, which fails fast while the broker
		// stays unreachable, instead of letting every send wait out its
		// timeout on the old one.
		p.session.reset(s.generation, err)
	} else {
		p.session.fail(s.generation, err)
	}
	var linkErr *amqp.LinkError
	if !errors.As(err, &linkErr) && !broken(err) && !errors.Is(err, context.DeadlineExceeded) {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if current, ok := p.senders[target]; ok && current.link == s.link {
		delete(p.senders, target)
	}
}

func (p *publisher) Close() error {
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(closeTimeout):
	}
	return p.session.close()
}

type ack chan error

func (a ack) Wait(ctx context.Context) error {
	select {
	case err := <-a:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}
