// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package broker is the broker sink: it sends OTLP data to a message broker
// through the driver its spec names. Each record goes to the destination its
// CEL expression returns; the records of one signal and destination become
// one message with an OTLP protobuf body, compressed with `compression`.
// With `claim_check`, the body is stored as an object and the message holds
// a claim to it, see package claimcheck.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"

	contract "github.com/go-tram/tram/internal/adapters/broker"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/broker/drivers"
	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	storagedrivers "github.com/go-tram/tram/internal/adapters/objectstorage/drivers"
	"github.com/go-tram/tram/internal/adapters/sink/base"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

const (
	Type = "broker"

	// Bounds the messages a sink has in flight, so a fast sink cannot make
	// the broker buffer without bounds. A sink at the bound waits instead,
	// which slows its source down.
	defaultMaxPending = 256

	// Bounds the uploads of one event that run at once.
	maxUploads = 8
)

type Sink struct {
	*base.Sink[Spec]

	destinations programs
	// Nil without partitioning.
	partitions *partitions
	// Nil without claim check.
	claims *claims

	// Returns the body as it is without compression.
	compress func([]byte) ([]byte, error)

	publisher contract.Publisher
	logger    *slog.Logger
}

func New(
	sink domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	line domain.LineContext,
) (*Sink, error) {
	return newSink(sink, validator, logger,
		drivers.NewPublisherFactory(validator), storagedrivers.NewFactory(validator), line)
}

// newSink is [New] with the drivers to resolve the spec's `driver` and the
// claim check's store from, so tests can inject in-memory ones; see
// export_test.go.
func newSink(
	sink domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	driverFactory driver.Factory[contract.PublisherDriver],
	storeFactory driver.Factory[objectstorage.Driver],
	line domain.LineContext,
) (*Sink, error) {
	p, err := parse(sink, validator, driverFactory, storeFactory)
	if err != nil {
		return nil, err
	}
	compress, err := compression.Compressor(p.base.Spec().Compression)
	if err != nil {
		return nil, err
	}
	if p.claims != nil {
		groups := objectstorage.NewGroups(otel.GetMeterProvider(), sink.Metrics)
		if p.claims.writer, err = newWriter(p.base.Name(), p.base.Spec(), p.store, groups, line); err != nil {
			return nil, err
		}
	}
	logger = logger.With(slog.String("sink", sink.Name))
	publisher, err := p.driver.NewPublisher(p.opts, contract.PublisherConfig{
		Name:       "sink " + sink.Name,
		MaxPending: maxPending(p.base.Spec()),
	}, logger)
	if err != nil {
		if p.claims != nil {
			_ = p.claims.writer.Close()
		}
		return nil, err
	}
	return &Sink{
		Sink: p.base, destinations: p.destinations, partitions: p.partitions, claims: p.claims,
		compress: compress, publisher: publisher, logger: logger,
	}, nil
}

// Check validates sink like New, without connecting to the broker or the
// claim check's store.
func Check(sink domain.SinkSpec, validator *validator.Validate) error {
	p, err := parse(sink, validator, drivers.NewPublisherFactory(validator), storagedrivers.NewFactory(validator))
	if err != nil {
		return err
	}
	if p.claims != nil {
		// A store is created from its options without contacting it.
		writer, writerErr := newWriter(p.base.Name(), p.base.Spec(), p.store, metrics.Groups{}, domain.LineContext{})
		if writerErr != nil {
			return writerErr
		}
		_ = writer.Close()
	}
	return p.driver.CheckPublisher(p.opts)
}

// parsed is a sink's spec split into the generic part, compiled, and the
// options of the broker and the claim check's store.
type parsed struct {
	compiled

	base   *base.Sink[Spec]
	driver contract.PublisherDriver
	opts   map[string]any
	// Nil without claim check.
	store *claimcheck.Store
}

func parse(
	sink domain.SinkSpec,
	validator *validator.Validate,
	driverFactory driver.Factory[contract.PublisherDriver],
	storeFactory driver.Factory[objectstorage.Driver],
) (parsed, error) {
	spec, store, err := claimcheck.Split(sink.Spec, storeFactory)
	if err != nil {
		return parsed{}, err
	}
	generic, opts, drv, err := driver.Split(spec, driverFactory)
	if err != nil {
		return parsed{}, err
	}
	b, err := base.New[Spec](sink.Name, sink.From, generic, validator)
	if err != nil {
		return parsed{}, err
	}
	c, err := compile(b.Spec())
	if err != nil {
		return parsed{}, err
	}
	return parsed{compiled: c, base: b, driver: drv, opts: opts, store: store}, nil
}

func newWriter(
	name string,
	spec *Spec,
	store *claimcheck.Store,
	groups metrics.Groups,
	line domain.LineContext,
) (*claimcheck.Writer, error) {
	timeout, err := claimcheck.ParseTimeout(spec.ClaimCheck.Timeout)
	if err != nil {
		return nil, err
	}
	objects, err := store.Driver.NewStore(store.Opts)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", claimcheck.Field, err)
	}
	objects = objectstorage.WithMetrics(objects, groups, line, name, objectstorage.ClaimCheckNames())
	return claimcheck.NewWriter(objects, spec.Compression, timeout, claimSource(name)), nil
}

func maxPending(spec *Spec) int {
	if spec.MaxPending != 0 {
		return spec.MaxPending
	}
	return defaultMaxPending
}

func (s *Sink) Notify(ctx context.Context, event *domain.Event) error {
	messages, err := s.group(event, s.publisher.CheckDestination)
	if err != nil {
		// Resolving the destinations of the same event fails the same way
		// again, so the event is rejected instead of retried. It must not
		// count as delivered either, which would lose it silently.
		s.logger.WarnContext(ctx, "Could not resolve destination, rejecting event", slog.Any("error", err))
		return domain.Rejectf("could not resolve destination: %w", err)
	}
	if err = s.send(ctx, messages); err != nil {
		if errors.Is(err, objectstorage.ErrRejected) {
			// The store refuses the same object on every try.
			s.logger.WarnContext(ctx, "Claim check store rejected an object, rejecting event", slog.Any("error", err))
			return domain.Reject(err)
		}
		if errors.Is(err, contract.ErrMessageTooLarge) {
			// The same message is too large on every try, so retrying would
			// never end.
			s.logger.WarnContext(ctx, "Message too large for the broker, rejecting event", slog.Any("error", err))
			return domain.Reject(err)
		}
		return fmt.Errorf("failed to send event: %w", err)
	}
	return nil
}

// send encodes and publishes the messages one after another without waiting
// in between, so the broker stores the first ones while the rest are still
// being encoded, and then waits for every acknowledgement. A message that
// cannot be published stops the rest of the event; those already published
// stay. Bodies that go through the claim check are stored first, all of
// them, so an event whose upload fails publishes nothing.
func (s *Sink) send(ctx context.Context, messages []message) error {
	claims, err := s.upload(ctx, messages)
	if err != nil {
		return err
	}
	acks := make([]contract.Ack, 0, len(messages))
	for i, m := range messages {
		var bodies [][]byte
		var encodeErr error
		if m.claimed {
			bodies = [][]byte{claims[i]}
		} else {
			bodies, encodeErr = s.encode(ctx, m)
		}
		if encodeErr != nil {
			err = encodeErr
			break
		}
		for _, body := range bodies {
			ack, publishErr := s.publisher.Publish(ctx, contract.Message{Destination: m.destination, Body: body})
			if publishErr != nil {
				err = publishErr
				break
			}
			acks = append(acks, ack)
		}
		if err != nil {
			break
		}
	}
	for _, ack := range acks {
		if ackErr := ack.Wait(ctx); ackErr != nil {
			err = errors.Join(err, ackErr)
			if ctx.Err() != nil {
				return err
			}
		}
	}
	return err
}

// encode returns the body of a message, or with `oversize: split` the bodies
// of the messages its records are split over, each within the limit. The
// limit applies to the body as sent, compressed if the sink compresses. A
// body over the limit fails with ErrMessageTooLarge, which rejects the event.
// upload returns the bodies to publish for the messages that go through the
// claim check, by index; their uploads run in parallel.
func (s *Sink) upload(ctx context.Context, messages []message) ([][]byte, error) {
	if s.claims == nil {
		return nil, nil
	}
	bodies := make([][]byte, len(messages))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(maxUploads)
	for i, m := range messages {
		if !m.claimed {
			continue
		}
		group.Go(func() error {
			body, err := s.offload(groupCtx, m)
			bodies[i] = body
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return bodies, nil
}

func (s *Sink) encode(ctx context.Context, m message) ([][]byte, error) {
	limit := s.limit()
	if s.Spec().Oversize != domain.OversizeSplit || limit == 0 {
		body, err := s.body(m.event)
		if err != nil {
			return nil, err
		}
		if limit > 0 && len(body) > limit {
			return nil, fmt.Errorf("%w: %d bytes, limit %d", contract.ErrMessageTooLarge, len(body), limit)
		}
		return [][]byte{body}, nil
	}
	bodies, err := domain.EncodeToFit(m.event, limit, s.body)
	if errors.Is(err, domain.ErrEntryTooLarge) {
		return nil, fmt.Errorf("%w: %w", contract.ErrMessageTooLarge, err)
	}
	if err != nil {
		return nil, err
	}
	if len(bodies) > 1 {
		s.logger.DebugContext(ctx, "Split a message larger than the limit",
			slog.String("destination", m.destination), slog.Int("messages", len(bodies)), slog.Int("limit", limit))
	}
	return bodies, nil
}

// body encodes event as OTLP protobuf and compresses it if the sink does.
func (s *Sink) body(event *domain.Event) ([]byte, error) {
	_, body, err := event.MarshalOTLPData()
	if err != nil {
		return nil, fmt.Errorf("failed to marshal event: %w", err)
	}
	if body, err = s.compress(body); err != nil {
		return nil, fmt.Errorf("failed to compress event: %w", err)
	}
	return body, nil
}

// limit is the largest body the sink sends: the smaller of max_payload_bytes
// and the broker's limit, 0 if neither is known.
func (s *Sink) limit() int {
	limit := s.publisher.MaxMessageSize()
	if own := s.Spec().MaxPayloadBytes; own > 0 && (limit == 0 || own < limit) {
		limit = own
	}
	return limit
}

func (s *Sink) Stop() error {
	err := s.publisher.Close()
	if s.claims != nil {
		err = errors.Join(err, s.claims.writer.Close())
	}
	return err
}
