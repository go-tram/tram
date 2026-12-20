// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package broker is the broker source: it receives OTLP data from a message
// broker through the driver its spec names. Every message is one serialized
// OTLP payload of the signal the spec names. With `claim_check`, a message may
// instead hold a claim to an object the broker sink stored; the source
// fetches and verifies the object, see package claimcheck.
package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel"

	contract "github.com/go-tram/tram/internal/adapters/broker"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/broker/consume"
	"github.com/go-tram/tram/internal/adapters/broker/drivers"
	"github.com/go-tram/tram/internal/adapters/broker/partition"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	storagedrivers "github.com/go-tram/tram/internal/adapters/objectstorage/drivers"
	"github.com/go-tram/tram/internal/adapters/source/base"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/metrics"
)

const (
	Type = "broker"

	redeliveryDelay = 5 * time.Second
)

var ErrInvalidPartition = errors.New("invalid partition")

type Source struct {
	*base.Source[Spec]

	consumer *consume.Consumer
	// Nil without claim check.
	objects objectstorage.Store
}

func New(
	source domain.SourceSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	line domain.LineContext,
) (*Source, error) {
	return newSource(source, validator, logger,
		drivers.NewSubscriberFactory(validator), storagedrivers.NewFactory(validator), line)
}

// Check validates source like New, without connecting to the broker or the
// claim check's store.
func Check(source domain.SourceSpec, validator *validator.Validate) error {
	p, err := parse(source, validator, drivers.NewSubscriberFactory(validator), storagedrivers.NewFactory(validator))
	if err != nil {
		return err
	}
	if p.store != nil {
		// A store is created from its options without contacting it.
		_, objects, readerErr := newReader(
			p.base.Spec(),
			p.store,
			metrics.Groups{},
			domain.LineContext{},
			p.base.Name(),
		)
		if readerErr != nil {
			return readerErr
		}
		_ = objects.Close()
	}
	return p.driver.CheckSubscriber(p.opts)
}

// newSource is [New] with the drivers to resolve the spec's `driver` and the
// claim check's store from, so tests can inject in-memory ones; see
// export_test.go.
func newSource(
	source domain.SourceSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	driverFactory driver.Factory[contract.SubscriberDriver],
	storeFactory driver.Factory[objectstorage.Driver],
	line domain.LineContext,
) (*Source, error) {
	p, err := parse(source, validator, driverFactory, storeFactory)
	if err != nil {
		return nil, err
	}
	s := &Source{Source: p.base}
	var resolve func(context.Context, []byte) ([]byte, error)
	if p.store != nil {
		var reader *claimcheck.Reader
		groups := objectstorage.NewGroups(otel.GetMeterProvider(), source.Metrics)
		if reader, s.objects, err = newReader(p.base.Spec(), p.store, groups, line, p.base.Name()); err != nil {
			return nil, err
		}
		resolve = reader.Resolve
	}
	logger = logger.With(slog.String("source", source.Name))
	subscriber, err := p.driver.NewSubscriber(p.opts, contract.SubscriberConfig{
		Name:     "source " + source.Name,
		Capacity: workersOf(p.base.Spec()),
	}, logger)
	if err != nil {
		return nil, errors.Join(err, s.closeObjects())
	}
	s.consumer = consume.New(consume.Config{
		Subscriber: subscriber,
		Workers:    workersOf(p.base.Spec()),
		Signal:     domain.Signal(p.base.Spec().Signal),
		Resolve:    resolve,
		Notify:     s.NotifySubscribers,
		RetryDelay: func(contract.Delivery) time.Duration { return redeliveryDelay },
		Logger:     logger,
	})
	return s, nil
}

// parsed is a source's spec split into the generic part and the options of
// the broker, with the partition expanded, and of the claim check's store.
type parsed struct {
	base   *base.Source[Spec]
	driver contract.SubscriberDriver
	opts   map[string]any
	// Nil without claim check.
	store *claimcheck.Store
}

func parse(
	source domain.SourceSpec,
	validator *validator.Validate,
	driverFactory driver.Factory[contract.SubscriberDriver],
	storeFactory driver.Factory[objectstorage.Driver],
) (parsed, error) {
	spec, store, err := claimcheck.Split(source.Spec, storeFactory)
	if err != nil {
		return parsed{}, err
	}
	generic, opts, drv, err := driver.Split(spec, driverFactory)
	if err != nil {
		return parsed{}, err
	}
	b, err := base.New[Spec](source.Name, generic, validator)
	if err != nil {
		return parsed{}, err
	}
	if opts, err = expandPartition(b.Spec(), opts); err != nil {
		return parsed{}, err
	}
	return parsed{base: b, driver: drv, opts: opts, store: store}, nil
}

func newReader(
	spec *Spec,
	store *claimcheck.Store,
	groups metrics.Groups,
	line domain.LineContext,
	nodeName string,
) (*claimcheck.Reader, objectstorage.Store, error) {
	timeout, err := claimcheck.ParseTimeout(spec.ClaimCheck.Timeout)
	if err != nil {
		return nil, nil, err
	}
	objects, err := store.Driver.NewStore(store.Opts)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", claimcheck.Field, err)
	}
	objectReader, ok := objects.(objectstorage.Reader)
	if !ok {
		_ = objects.Close()
		return nil, nil, errors.New("the claim check's object storage driver cannot read objects")
	}
	objectReader = objectstorage.WithReaderMetrics(objectReader, groups, line, nodeName,
		objectstorage.ClaimCheckNames())
	objects = objectReader
	claimReader, err := claimcheck.NewReader(objects, timeout)
	if err != nil {
		return nil, nil, errors.Join(fmt.Errorf("%s: %w", claimcheck.Field, err), objects.Close())
	}
	return claimReader, objects, nil
}

// expandPartition replaces {partition} in the driver's options with the
// partition of the key. Without partitioning the placeholder must not appear,
// and with it, it must: otherwise every key would read the same data.
func expandPartition(spec *Spec, opts map[string]any) (map[string]any, error) {
	p := spec.Partition
	part := 0
	if p != nil {
		part = partition.Of(p.Key, p.Count)
	}
	expanded, found := partition.ExpandAll(opts, part)
	switch {
	case p == nil && found:
		return nil, fmt.Errorf("%w: the driver's options contain %s, but partition is not set",
			ErrInvalidPartition, partition.Placeholder)
	case p != nil && !found:
		return nil, fmt.Errorf("%w: the driver's options need %s to read the key's partition",
			ErrInvalidPartition, partition.Placeholder)
	case p == nil:
		return opts, nil
	}
	out, _ := expanded.(map[string]any)
	return out, nil
}

func workersOf(spec *Spec) int {
	return int(max(spec.Workers, 1))
}

// Run consumes until Stop. Deliveries use ctx, not the stop context, so
// messages being handled when the source stops are still acknowledged.
func (s *Source) Run(ctx context.Context) error { return s.consumer.Run(ctx) }

// Stop also releases the claim check store's idle connections; fetches still
// running keep theirs.
func (s *Source) Stop() error { return errors.Join(s.consumer.Stop(), s.closeObjects()) }

func (s *Source) closeObjects() error {
	if s.objects == nil {
		return nil
	}
	return s.objects.Close()
}
