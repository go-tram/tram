// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package decryption is a stage that reverses the encryption stage: it
// decrypts the target attribute of every log record, span and data point,
// removes it and puts the fields it held back where they were. Entries
// without the target pass through unchanged, so the stage is idempotent.
// The target holds a JWE (RFC 7516); see [sealed] for the format.
package decryption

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
	"github.com/go-tram/tram/internal/ports"
)

// Type is the stage's type in a line spec.
const Type = "decryption"

// DefaultTarget is the attribute that holds the encrypted fields when the
// spec does not name one.
const DefaultTarget = "tram.encrypted"

// Decryption decrypts the target of every entry and restores its fields.
type Decryption struct {
	*base.Stage[Spec]

	decrypter ports.Decrypter
	parser    sealed.Parser
	target    string
	logger    *slog.Logger
}

// New creates a decryption stage.
func New(stage domain.StageSpec, validator *validator.Validate, logger *slog.Logger) (*Decryption, error) {
	generic, opts, drv, err := driver.Split(stage.Spec, drivers.NewFactory())
	if err != nil {
		return nil, err
	}
	baseStage, err := base.New[Spec](stage.Name, stage.From, generic, validator)
	if err != nil {
		return nil, err
	}
	target := baseStage.Spec().Target
	if target == "" {
		target = DefaultTarget
	}
	if err = sealed.CheckTarget(target); err != nil {
		return nil, err
	}
	decrypter, err := drv.NewDecrypter(opts, validator)
	if err != nil {
		return nil, err
	}
	return &Decryption{
		Stage:     baseStage,
		decrypter: decrypter,
		target:    target,
		logger:    logger.With(slog.String("stage", stage.Name)),
	}, nil
}

// Notify passes on a copy of the event with every entry decrypted. An entry
// that cannot be decrypted rejects the whole event.
func (s *Decryption) Notify(ctx context.Context, event *domain.Event) error {
	out := *event
	var err error
	if event.Logs != nil {
		if out.Logs, err = sealed.Logs(event.Logs, s.open(ctx, sealed.SignalLogs)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	if event.Metrics != nil {
		if out.Metrics, err = sealed.Metrics(event.Metrics, s.open(ctx, sealed.SignalMetrics)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	if event.Traces != nil {
		if out.Traces, err = sealed.Traces(event.Traces, s.open(ctx, sealed.SignalTraces)); err != nil {
			return fmt.Errorf("%w: %w", domain.ErrEventRejected, err)
		}
	}
	return s.NotifySubscribers(ctx, &out)
}

// open returns the function that decrypts one entry of signal.
func (s *Decryption) open(ctx context.Context, signal sealed.Signal) sealed.EntryFunc {
	return func(attrs []*commonpb.KeyValue, body *commonpb.AnyValue) ([]*commonpb.KeyValue, *commonpb.AnyValue, error) {
		compact, rest, found, err := s.takeTarget(attrs)
		if err != nil || !found {
			return attrs, body, err
		}
		jwe, err := s.parser.Parse(compact)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
		}
		if err = s.check(jwe, signal); err != nil {
			return nil, nil, err
		}
		plaintext, err := jwe.Open(ctx, s.decrypter)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
		}
		bundle, err := sealed.UnmarshalBundle(plaintext)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %w", ErrDecryptionFailed, err)
		}
		return bundle.Restore(rest, body)
	}
}

// check compares the header of a JWE with the stage and with where it was
// found. The header is authenticated, so its values are the ones the
// encryption stage wrote; a JWE moved to another attribute or signal fails
// here.
func (s *Decryption) check(jwe sealed.JWE, signal sealed.Signal) error {
	h := jwe.Header
	switch {
	case h.Enc != sealed.ContentEncryption:
		return fmt.Errorf("%w: enc %q", ErrAlgorithmUnsupported, h.Enc)
	case h.Alg != s.decrypter.KeyAlgorithm():
		return fmt.Errorf("%w: alg %q, stage reads %q", ErrKeyMismatch, h.Alg, s.decrypter.KeyAlgorithm())
	case h.Kid != s.decrypter.KeyID():
		return fmt.Errorf("%w: entry key %q, stage key %q", ErrKeyMismatch, h.Kid, s.decrypter.KeyID())
	case h.Target != s.target || h.Signal != signal:
		return fmt.Errorf("%w: sealed for %s of %s, found in %s of %s",
			ErrContextMismatch, h.Target, h.Signal, s.target, signal)
	}
	return nil
}

// takeTarget returns the value of the target attribute and the other
// attributes; found is false if the entry has no target.
func (s *Decryption) takeTarget(attrs []*commonpb.KeyValue) (string, []*commonpb.KeyValue, bool, error) {
	for i, attr := range attrs {
		if attr.GetKey() != s.target {
			continue
		}
		value, ok := attr.GetValue().GetValue().(*commonpb.AnyValue_StringValue)
		if !ok {
			return "", nil, false, fmt.Errorf("%w: %s", ErrTargetNotString, s.target)
		}
		rest := make([]*commonpb.KeyValue, 0, len(attrs)-1)
		rest = append(rest, attrs[:i]...)
		rest = append(rest, attrs[i+1:]...)
		return value.StringValue, rest, true, nil
	}
	return "", nil, false, nil
}
