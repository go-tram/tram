// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"

	"cel.dev/cel-go/cel"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/sink/celentry"
	"github.com/go-tram/tram/internal/core/domain"
)

// groupSeparator joins a destination and a claim check key prefix into the key
// records are grouped by. Destinations and object keys hold no NUL byte.
const groupSeparator = "\x00"

var ErrInvalidClaimCheck = errors.New("invalid claim check")

// claims stores the bodies of the signals that go through the claim check.
type claims struct {
	writer *claimcheck.Writer
	// keys returns the key prefix of a record's object; only programs of
	// signals in claimed are set.
	keys      programs
	claimed   signals
	threshold int
}

type signals struct{ logs, metrics, traces bool }

func compileClaims(spec *Spec, extra ...cel.EnvOption) (*claims, error) {
	c := spec.ClaimCheck
	if c == nil {
		return nil, nil //nolint:nilnil // No claim check is no error.
	}
	destination := spec.Destination
	for _, signal := range []struct{ name, destination, key string }{
		{logsName, destination.Logs, c.Key.Logs},
		{metricsName, destination.Metrics, c.Key.Metrics},
		{tracesName, destination.Traces, c.Key.Traces},
	} {
		if signal.destination == "" && signal.key != "" {
			return nil, fmt.Errorf("%w: claim_check.key.%s is set, but %s are not sent",
				ErrInvalidClaimCheck, signal.name, signal.name)
		}
	}
	keys, err := compilePrograms(
		celentry.Expressions{Logs: c.Key.Logs, Metrics: c.Key.Metrics, Traces: c.Key.Traces}, extra...)
	if err != nil {
		return nil, fmt.Errorf("%w: key: %w", ErrInvalidClaimCheck, err)
	}
	return &claims{
		keys:      keys,
		claimed:   signals{logs: c.Key.Logs != "", metrics: c.Key.Metrics != "", traces: c.Key.Traces != ""},
		threshold: c.ThresholdBytes,
	}, nil
}

// claimResolver extends resolve, which returns a record's destination, by the
// key prefix of its object, so records are grouped by both. Without a claim
// check for the signal, it returns resolve.
func (s *Sink) claimResolver(resolve celentry.Resolve, claimed bool, keyProgram cel.Program) celentry.Resolve {
	if !claimed {
		return resolve
	}
	return func(program cel.Program, vars *celentry.Vars) (string, error) {
		destination, err := resolve(program, vars)
		if err != nil {
			return "", err
		}
		prefix, err := celentry.String(keyProgram, vars)
		if err != nil {
			return "", fmt.Errorf("claim check key: %w", err)
		}
		return destination + groupSeparator + prefix, nil
	}
}

// splitGroup returns the destination and key prefix a claimResolver joined.
func splitGroup(key string, claimed bool) (string, string) {
	if !claimed {
		return key, ""
	}
	destination, prefix, _ := strings.Cut(key, groupSeparator)
	return destination, prefix
}

// offload returns the body to publish for a message whose signal goes through
// the claim check: the body itself up to the threshold and the broker's limit,
// and otherwise the claim of the object it was stored in.
func (s *Sink) offload(ctx context.Context, m message) ([]byte, error) {
	body, err := s.body(m.event)
	if err != nil {
		return nil, err
	}
	limit := s.limit()
	if len(body) <= s.claims.threshold && (limit == 0 || len(body) <= limit) {
		return body, nil
	}
	return s.claims.writer.Put(ctx, signalOf(m.event), m.prefix, body)
}

// claimSource returns the CloudEvents source of the claims a sink writes.
func claimSource(sink string) string {
	return "/tram/sinks/" + url.PathEscape(sink)
}

// signalOf returns the signal of a message's event, which holds only one.
func signalOf(event *domain.Event) domain.Signal {
	switch {
	case event.Metrics != nil:
		return domain.SignalMetrics
	case event.Traces != nil:
		return domain.SignalTraces
	default:
		return domain.SignalLogs
	}
}
