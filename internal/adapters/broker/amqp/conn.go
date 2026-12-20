// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package amqp

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/Azure/go-amqp"

	"github.com/go-tram/tram/internal/adapters/broker"
)

const (
	// How long dialing, opening a session or attaching a link may take.
	connectTimeout = 10 * time.Second
	// How long a session that failed to open stays down before the next
	// attempt: the first wait, doubled after every further failure up to
	// the most.
	minDownTime    = time.Second
	maxDownTime    = 30 * time.Second
	downTimeGrowth = 2
	// How long a caller waits for an attempt to open the session again
	// after it was lost: a broker that restarts is back within it, one that
	// cannot be reached fails the caller at once instead of holding its
	// event for a connect timeout.
	reopenWait = 500 * time.Millisecond
)

// timing holds the driver's timeouts; tests shorten them.
type timing struct {
	connect, send, minDown, maxDown, reopenWait time.Duration
}

func defaultTiming() timing {
	return timing{
		connect: connectTimeout, send: sendTimeout,
		minDown: minDownTime, maxDown: maxDownTime, reopenWait: reopenWait,
	}
}

// session is a connection with one session that is opened on first use and
// opened again after it failed: go-amqp does not reconnect by itself, so
// without it a broker restart would stop the line for good.
//
// Only one attempt to open a session runs at a time, independent of the
// callers. The first one is waited for as long as a caller's context allows,
// one after the session was lost only for reopenWait, and one after a failed
// attempt not at all. After a
// failed attempt the session is down for a growing while, and every caller
// fails at once with broker.ErrUnavailable instead of trying again: while the
// broker cannot be reached, events fail in milliseconds instead of holding
// their memory for a connect timeout each.
type session struct {
	spec   ConnectionSpec
	name   string
	logger *slog.Logger
	timing timing

	mu   sync.Mutex
	conn *amqp.Conn
	sess *amqp.Session
	// generation counts the sessions opened, so callers can tell whether
	// the session they used is still the current one.
	generation int
	// opening is closed when the running attempt to open a session ends;
	// nil while none runs.
	opening chan struct{}
	// downUntil is when the next attempt may start after a failed one,
	// downFor how long the last wait was, and cause why the attempt failed.
	downUntil time.Time
	downFor   time.Duration
	cause     error
	// closed is set by close; an attempt that ends after it closes what it
	// opened.
	closed bool
}

func newSession(spec ConnectionSpec, name string, logger *slog.Logger, t timing) *session {
	return &session{spec: spec, name: name, logger: logger, timing: t}
}

// get returns the current session, opening one if there is none. It fails
// at once with broker.ErrUnavailable while the session is down after a
// failed attempt.
func (s *session) get(ctx context.Context) (*amqp.Session, int, error) {
	for {
		s.mu.Lock()
		if s.sess != nil {
			sess, generation := s.sess, s.generation
			s.mu.Unlock()
			return sess, generation, nil
		}
		if s.closed {
			s.mu.Unlock()
			return nil, 0, fmt.Errorf("%w: AMQP connection closed", broker.ErrUnavailable)
		}
		if s.opening == nil {
			if wait := time.Until(s.downUntil); wait > 0 {
				err := fmt.Errorf("%w: AMQP broker, next attempt in %s: %w",
					broker.ErrUnavailable, wait.Round(time.Millisecond), s.cause)
				s.mu.Unlock()
				return nil, 0, err
			}
			s.opening = make(chan struct{})
			//nolint:gosec // The attempt is shared by all callers and must outlive the one that started it.
			go s.open(s.opening)
		}
		// The first attempt is waited for as the context allows, one after
		// a lost session for reopenWait, and one after a failed attempt
		// not at all: the broker was unreachable a moment ago.
		opening, first, retry := s.opening, s.generation == 0 && s.cause == nil, s.cause != nil
		s.mu.Unlock()

		if retry {
			return nil, 0, fmt.Errorf("%w: AMQP broker, reconnecting", broker.ErrUnavailable)
		}
		if first {
			select {
			case <-opening:
			case <-ctx.Done():
				return nil, 0, ctx.Err()
			}
			continue
		}
		timer := time.NewTimer(s.timing.reopenWait)
		select {
		case <-opening:
			timer.Stop()
		case <-timer.C:
			return nil, 0, fmt.Errorf("%w: AMQP broker, reconnecting", broker.ErrUnavailable)
		case <-ctx.Done():
			timer.Stop()
			return nil, 0, ctx.Err()
		}
	}
}

// open tries once to open a connection and session, without the lock held
// and independent of the callers' contexts: a caller that gives up does not
// end the attempt for the others. It closes done when it is over.
func (s *session) open(done chan struct{}) {
	ctx, cancel := context.WithTimeout(context.Background(), s.timing.connect)
	defer cancel()
	conn, sess, err := s.dial(ctx)

	s.mu.Lock()
	defer s.mu.Unlock()
	defer close(done)
	s.opening = nil
	if err == nil && s.closed {
		_ = conn.Close()
		return
	}
	if err != nil {
		s.downFor = min(max(downTimeGrowth*s.downFor, s.timing.minDown), s.timing.maxDown)
		s.downUntil = time.Now().Add(s.downFor)
		s.cause = err
		s.logger.Warn("Could not connect to AMQP broker, failing fast until the next attempt",
			slog.String("connection", s.name), slog.Duration("next_attempt_in", s.downFor), slog.Any("error", err))
		return
	}
	s.conn, s.sess = conn, sess
	s.generation++
	if s.generation > 1 {
		s.logger.Info("Reconnected to AMQP broker", slog.String("connection", s.name))
	}
	s.downFor, s.downUntil, s.cause = 0, time.Time{}, nil
}

func (s *session) dial(ctx context.Context) (*amqp.Conn, *amqp.Session, error) {
	opts := &amqp.ConnOptions{ContainerID: "tram " + s.name, SASLType: amqp.SASLTypeAnonymous()}
	if s.spec.Username != "" {
		opts.SASLType = amqp.SASLTypePlain(s.spec.Username, s.spec.Password)
	}
	if s.spec.InsecureSkipVerify {
		//nolint:gosec // Skipping the verification is an explicit option for tests.
		opts.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: true}
	}
	conn, err := amqp.Dial(ctx, s.spec.URL, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to connect to AMQP broker: %w", err)
	}
	sess, err := conn.NewSession(ctx, nil)
	if err != nil {
		_ = conn.Close()
		return nil, nil, fmt.Errorf("failed to open AMQP session: %w", err)
	}
	return conn, sess, nil
}

// fail closes the session of generation after err, if err means it is no
// longer usable, so the next get opens a new one.
func (s *session) fail(generation int, err error) {
	if broken(err) {
		s.reset(generation, err)
	}
}

// reset closes the session of generation, if it is still the current one,
// so the next get opens a new one.
func (s *session) reset(generation int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if generation != s.generation || s.conn == nil {
		return
	}
	s.logger.Warn("Lost AMQP connection, reconnecting", slog.String("connection", s.name), slog.Any("error", err))
	// Closing waits for the broker, which may not answer: in the background.
	go func(conn *amqp.Conn) { _ = conn.Close() }(s.conn)
	s.conn, s.sess = nil, nil
}

func (s *session) close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	if s.conn == nil {
		return nil
	}
	err := s.conn.Close()
	s.conn, s.sess = nil, nil
	return err
}

// broken reports whether err ended the connection or session.
func broken(err error) bool {
	var connErr *amqp.ConnError
	var sessErr *amqp.SessionError
	return errors.As(err, &connErr) || errors.As(err, &sessErr)
}
