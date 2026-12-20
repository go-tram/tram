// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sink

import (
	"fmt"
	"log/slog"

	"github.com/go-playground/validator/v10"

	store "github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/sink/broker"
	"github.com/go-tram/tram/internal/adapters/sink/buffer"
	"github.com/go-tram/tram/internal/adapters/sink/debug"
	"github.com/go-tram/tram/internal/adapters/sink/noop"
	"github.com/go-tram/tram/internal/adapters/sink/objectstorage"
	"github.com/go-tram/tram/internal/adapters/sink/otlp"
	"github.com/go-tram/tram/internal/core/domain"
)

// Factory creates the sinks by their type. Sinks with drivers resolve them
// themselves, each through its own drivers package.
type Factory struct {
	validator *validator.Validate
	logger    *slog.Logger
	dataDir   string
}

// Option configures the factory.
type Option func(*Factory)

// WithDataDir is the data directory of the instance, where buffer sinks keep
// their queues. Without it, buffer sinks fail to build.
func WithDataDir(dir string) Option {
	return func(f *Factory) { f.dataDir = dir }
}

func NewFactory(logger *slog.Logger, opts ...Option) *Factory {
	f := &Factory{
		validator: validator.New(validator.WithRequiredStructEnabled()),
		logger:    logger,
	}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// New creates the sink of spec for line.
// Only those that keep claim checks or objects in object storage record
// metrics of their own, in the groups of [store.MetricGroups].
func (f *Factory) New(spec domain.SinkSpec, line domain.LineContext) (domain.Sink, error) {
	if err := metricGroups(spec.Type).Check(spec.Metrics); err != nil {
		return nil, err
	}
	switch spec.Type {
	case broker.Type:
		return broker.New(spec, f.validator, f.logger, line)
	case buffer.Type:
		return buffer.New(spec, f.validator, f.logger, f.dataDir)
	case noop.Type:
		return noop.New(spec, f.validator, f.logger)
	case debug.Type:
		return debug.New(spec, f.validator, f.logger)
	case otlp.Type:
		return otlp.New(spec, f.validator, f.logger)
	case objectstorage.Type:
		return objectstorage.New(spec, f.validator, f.logger, line)
	default:
		return nil, fmt.Errorf("%w: %q", domain.ErrInvalidSinkType, spec.Type)
	}
}

// Check validates spec like New, without contacting external systems: a
// broker sink only checks its options, every other sink is created and
// stopped again. A buffer sink opens its queue in the factory's data
// directory, so check with a data directory of its own.
func (f *Factory) Check(spec domain.SinkSpec) error {
	if err := metricGroups(spec.Type).Check(spec.Metrics); err != nil {
		return err
	}
	if spec.Type == broker.Type {
		return broker.Check(spec, f.validator)
	}
	s, err := f.New(spec, domain.LineContext{})
	if err != nil {
		return err
	}
	return s.Stop()
}

// metricGroups are the groups of the own metrics of the sinks of typ: those
// of object storage for the sinks that keep objects or claim checks there,
// none for the others.
func metricGroups(typ string) domain.MetricGroups {
	switch typ {
	case broker.Type, objectstorage.Type:
		return store.MetricGroups()
	default:
		return nil
	}
}
