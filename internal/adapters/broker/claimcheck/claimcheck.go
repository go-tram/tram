// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package claimcheck moves message bodies of the broker sink into object
// storage and has the broker source fetch them back. The sink uploads a body
// as one object and publishes a small claim in its place; the source reads
// the claim, fetches the object and verifies it before it decodes the body.
// The broker carries only claims, so its message size and disk no longer bound
// the data, and every broker works the same way.
//
// A claim is JSON, so it can be told apart from an inline body: OTLP protobuf
// and compressed bodies never start with '{'.
//
//	{"tram.claim":{"key":"tenant-a/0199….otlp.pb.zst","size":81234,"sha256":"…"}}
//
// The object holds the body as the sink would have published it: OTLP
// protobuf, compressed with the sink's compression.
package claimcheck

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
)

// Field is the option of the broker source and sink that holds the claim
// check's settings.
const Field = "claim_check"

var (
	// ErrInvalid marks a claim that cannot be read.
	ErrInvalid = errors.New("invalid claim")
	// ErrMissing marks a claim whose object is not in the store, e.g. because
	// the bucket's lifecycle rule removed it.
	ErrMissing = errors.New("claimed object missing")
	// ErrCorrupt marks an object whose size or checksum differs from its claim.
	ErrCorrupt = errors.New("claimed object corrupt")
)

// marker starts every claim. encoding/json writes the struct's only field
// first and without spaces.
var marker = []byte(`{"tram.claim":`) //nolint:gochecknoglobals // A constant byte prefix.

// Claim points to the object that holds a message body.
type Claim struct {
	// Key of the object in the store.
	Key string `json:"key"`
	// Size of the object in bytes.
	Size int64 `json:"size"`
	// SHA256 is the object's checksum, hex-encoded.
	SHA256 string `json:"sha256"`
}

type envelope struct {
	Claim *Claim `json:"tram.claim"`
}

// Marshal returns the message body that stands for the object.
func Marshal(c Claim) []byte {
	// A struct of strings and an integer always marshals.
	body, _ := json.Marshal(envelope{Claim: &c})
	return body
}

// Unmarshal returns the claim in body, and false for a body that is no claim.
// An error wraps ErrInvalid.
func Unmarshal(body []byte) (Claim, bool, error) {
	if !bytes.HasPrefix(body, marker) {
		return Claim{}, false, nil
	}
	var e envelope
	if err := json.Unmarshal(body, &e); err != nil {
		return Claim{}, true, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	switch {
	case e.Claim == nil || e.Claim.Key == "":
		return Claim{}, true, fmt.Errorf("%w: no key", ErrInvalid)
	case e.Claim.Size <= 0:
		return Claim{}, true, fmt.Errorf("%w: size %d", ErrInvalid, e.Claim.Size)
	case len(e.Claim.SHA256) != hexSHA256Len:
		return Claim{}, true, fmt.Errorf("%w: sha256 %q", ErrInvalid, e.Claim.SHA256)
	}
	return *e.Claim, true, nil
}

// Store is the claim check's object store driver with its options.
type Store struct {
	Driver objectstorage.Driver
	Opts   map[string]any
}

// Split takes the store driver's options out of the claim check settings in
// spec, like driver.Split does for the broker's, so the rest parses into the
// component's spec. Without claim check settings, the store is nil.
func Split(spec map[string]any, drivers driver.Factory[objectstorage.Driver]) (map[string]any, *Store, error) {
	raw, ok := spec[Field]
	if !ok {
		return spec, nil, nil
	}
	settings, ok := raw.(map[string]any)
	if !ok {
		return nil, nil, fmt.Errorf("%s must be an object", Field)
	}
	generic, opts, drv, err := driver.Split(settings, drivers)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: %w", Field, err)
	}
	out := maps.Clone(spec)
	out[Field] = generic
	return out, &Store{Driver: drv, Opts: opts}, nil
}

// ParseTimeout parses the claim check's timeout, a Go duration; 0 means none.
func ParseTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	timeout, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: invalid timeout: %w", Field, err)
	}
	if timeout < 0 {
		return 0, fmt.Errorf("%s: invalid timeout: %s is negative", Field, raw)
	}
	return timeout, nil
}
