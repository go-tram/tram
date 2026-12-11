// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package sealed is the format the encryption stage writes and the
// decryption stage reads: the fields an encryption stage lists are taken out
// of a log record, span or data point, bundled, encrypted as one, and stored
// in a single attribute, the target, as a JWE (RFC 7516) in compact
// serialization whose payload is the OTLP JSON of the fields. Decryption puts
// them back where they were; any JWE library with the key can decrypt it as
// well. See docs/adr/0026-encrypt-fields-as-one-sealed-attribute.md.
package sealed

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Signal is the kind of entry a bundle was taken from. It is part of the
// authenticated data, so a bundle of a log record cannot be moved to a span.
type Signal string

const (
	SignalLogs    Signal = "logs"
	SignalMetrics Signal = "metrics"
	SignalTraces  Signal = "traces"
)

// FieldBody names the body of a log record in a field list.
const FieldBody = "body"

var (
	// ErrInvalidField is a field that is neither `body` nor
	// `attributes["key"]`.
	ErrInvalidField = errors.New(`invalid field: want body or attributes["key"]`)
	// ErrBodyNotLogs is `body` in the fields of a signal without bodies.
	ErrBodyNotLogs = errors.New("only log records have a body")
	// ErrDuplicateField is a field listed twice.
	ErrDuplicateField = errors.New("field listed twice")
	// ErrInvalidTarget is a target attribute name that cannot be used.
	ErrInvalidTarget = errors.New("invalid target attribute")
	// ErrTargetListed is a target that is also one of the fields to encrypt.
	ErrTargetListed = errors.New("the target attribute is listed as a field")
)

// attributePath matches attributes["key"] and attributes['key'].
var attributePath = regexp.MustCompile(`^attributes\[(?:"([^"]+)"|'([^']+)')\]$`)

// Fields are the fields an encryption stage takes out of the entries of one
// signal: the body (log records only) and attributes by key.
type Fields struct {
	Body       bool
	Attributes map[string]struct{}
}

// Empty reports whether no field is listed, so the signal passes unchanged.
func (f Fields) Empty() bool { return !f.Body && len(f.Attributes) == 0 }

// ParseFields parses the field list of one signal. `body` is allowed for
// logs only; target, the attribute the bundle is stored in, must not be
// listed.
func ParseFields(signal Signal, target string, list []string) (Fields, error) {
	fields := Fields{Attributes: make(map[string]struct{}, len(list))}
	for _, raw := range list {
		field := strings.TrimSpace(raw)
		if field == FieldBody {
			if signal != SignalLogs {
				return Fields{}, fmt.Errorf("%s: %w", signal, ErrBodyNotLogs)
			}
			if fields.Body {
				return Fields{}, fmt.Errorf("%s: %w: %s", signal, ErrDuplicateField, field)
			}
			fields.Body = true
			continue
		}
		match := attributePath.FindStringSubmatch(field)
		if match == nil {
			return Fields{}, fmt.Errorf("%s: %w: %q", signal, ErrInvalidField, raw)
		}
		key := match[1] + match[2]
		if key == target {
			return Fields{}, fmt.Errorf("%s: %w: %s", signal, ErrTargetListed, key)
		}
		if _, dup := fields.Attributes[key]; dup {
			return Fields{}, fmt.Errorf("%s: %w: %s", signal, ErrDuplicateField, field)
		}
		fields.Attributes[key] = struct{}{}
	}
	return fields, nil
}

// CheckTarget checks the name of the attribute a bundle is stored in.
func CheckTarget(target string) error {
	if target == "" || strings.TrimSpace(target) != target || strings.ContainsAny(target, " \t\n") {
		return fmt.Errorf("%w: %q", ErrInvalidTarget, target)
	}
	return nil
}
