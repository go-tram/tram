// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package encryption is a stage that takes the fields its spec lists out of
// every log record, span or data point, encrypts them as one bundle and
// stores the result in a single attribute, the target. Fields it does not
// list, e.g. the ones a sink's destination expression routes by, stay in
// cleartext. The target holds a JWE (RFC 7516); see [sealed] for the format.
package encryption

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/go-playground/validator/v10"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"

	"github.com/go-tram/tram/internal/adapters/crypto/drivers"
	"github.com/go-tram/tram/internal/adapters/crypto/sealed"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/stage/base"
	"github.com/go-tram/tram/internal/core/domain"
)

// Type is the stage's type in a line spec.
const Type = "encryption"

// DefaultTarget is the attribute that holds the encrypted fields when the
// spec does not name one.
const DefaultTarget = "tram.encrypted"

// Encryption encrypts the listed fields of every entry into the target.
type Encryption struct {
	*base.Stage[Spec]

	target  string
	logs    signalSealer
	metrics signalSealer
	traces  signalSealer
	logger  *slog.Logger
}

// signalSealer is what the stage encrypts of one signal, and how.
type signalSealer struct {
	signal sealed.Signal
	fields sealed.Fields
	sealer *sealed.Sealer
}

// New creates an encryption stage. Its driver creates the crypter with its
// first data key; the KMS driver wraps it here.
func New(stage domain.StageSpec, validator *validator.Validate, logger *slog.Logger) (*Encryption, error) {
	generic, opts, drv, err := driver.Split(stage.Spec, drivers.NewFactory())
	if err != nil {
		return nil, err
	}
	baseStage, err := base.New[Spec](stage.Name, stage.From, generic, validator)
	if err != nil {
		return nil, err
	}

	spec := baseStage.Spec()
	s := &Encryption{
		Stage:   baseStage,
		target:  spec.Target,
		logs:    signalSealer{signal: sealed.SignalLogs},
		metrics: signalSealer{signal: sealed.SignalMetrics},
		traces:  signalSealer{signal: sealed.SignalTraces},
		logger:  logger.With(slog.String("stage", stage.Name)),
	}
	if s.target == "" {
		s.target = DefaultTarget
	}
	if err = sealed.CheckTarget(s.target); err != nil {
		return nil, err
	}
	lists := map[sealed.Signal][]string{
		sealed.SignalLogs:    spec.Fields.Logs,
		sealed.SignalMetrics: spec.Fields.Metrics,
		sealed.SignalTraces:  spec.Fields.Traces,
	}
	for _, sig := range []*signalSealer{&s.logs, &s.metrics, &s.traces} {
		if sig.fields, err = sealed.ParseFields(sig.signal, s.target, lists[sig.signal]); err != nil {
			return nil, err
		}
	}
	if s.logs.fields.Empty() && s.metrics.fields.Empty() && s.traces.fields.Empty() {
		return nil, ErrNoFields
	}

	// The crypter last: the KMS driver wraps its data key over the network.
	crypter, err := drv.NewCrypter(opts, validator, s.logger)
	if err != nil {
		return nil, err
	}
	for _, sig := range []*signalSealer{&s.logs, &s.metrics, &s.traces} {
		if sig.sealer, err = sealed.NewSealer(crypter, sig.signal, s.target); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Notify passes on a copy of the event with the listed fields of every entry
// encrypted. Signals without fields are passed on as they are. An entry that
// cannot be encrypted rejects the whole event.
func (s *Encryption) Notify(ctx context.Context, event *domain.Event) error {
	out := *event
	var err error
	if event.Logs != nil && !s.logs.fields.Empty() {
		if out.Logs, err = sealed.Logs(event.Logs, s.seal(s.logs)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	if event.Metrics != nil && !s.metrics.fields.Empty() {
		if out.Metrics, err = sealed.Metrics(event.Metrics, s.seal(s.metrics)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	if event.Traces != nil && !s.traces.fields.Empty() {
		if out.Traces, err = sealed.Traces(event.Traces, s.seal(s.traces)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	return s.NotifySubscribers(ctx, &out)
}

// seal returns the function that encrypts the fields of one entry of a
// signal. Every entry gets the target, an empty bundle included, so its
// presence does not tell whether the entry had any of the fields.
func (s *Encryption) seal(sig signalSealer) sealed.EntryFunc {
	return func(attrs []*commonpb.KeyValue, body *commonpb.AnyValue) ([]*commonpb.KeyValue, *commonpb.AnyValue, error) {
		bundle, rest, body, err := sealed.Take(sig.fields, s.target, attrs, body)
		if err != nil {
			return nil, nil, err
		}
		plaintext, err := bundle.Marshal()
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrEncryptionFailed, err)
		}
		jwe, err := sig.sealer.Seal(plaintext)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrEncryptionFailed, err)
		}
		rest = append(rest, &commonpb.KeyValue{
			Key:   s.target,
			Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: jwe}},
		})
		return rest, body, nil
	}
}
