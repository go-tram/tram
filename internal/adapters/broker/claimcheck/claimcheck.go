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
// A claim is a CloudEvent in the JSON event format (structured mode, as the
// broker contract has no headers). Its dataref extension is the object's URI,
// the store's location and the key, e.g. s3://bucket/key; datasize and
// datasha256 let the source verify it. The source reads only from its own
// store and rejects a claim whose location differs. A claim can be told apart from an inline body by its first byte:
// OTLP protobuf and compressed bodies never start with '{'.
//
//	{"specversion":"1.0","id":"0199…","source":"/tram/sinks/out",
//	 "type":"io.github.go-tram.otlp.logs","time":"2026-12-14T10:00:00.123Z",
//	 "datacontenttype":"application/x-protobuf",
//	 "dataref":"s3://tram-claims/tenant-a/0199….otlp.pb.zst",
//	 "datasize":81234,"datasha256":"…"}
//
// The object holds the body as the sink would have published it: OTLP
// protobuf, compressed with the sink's compression.
package claimcheck

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"mime"
	"net/url"
	"strings"
	"time"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

// Field is the option of the broker source and sink that holds the claim
// check's settings.
const Field = "claim_check"

const (
	// SpecVersion is the CloudEvents version of the claims.
	SpecVersion = "1.0"
	// TypePrefix starts the CloudEvents type of a claim; the signal follows.
	TypePrefix = "io.github.go-tram.otlp."
)

var (
	// ErrInvalid marks a claim that cannot be read.
	ErrInvalid = errors.New("invalid claim")
	// ErrMissing marks a claim whose object is not in the store, e.g. because
	// the bucket's lifecycle rule removed it.
	ErrMissing = errors.New("claimed object missing")
	// ErrCorrupt marks an object whose size or checksum differs from its claim.
	ErrCorrupt = errors.New("claimed object corrupt")
)

// Claim points to the object that holds a message body.
type Claim struct {
	// ID is the CloudEvents id, the UUIDv7 in the object's name.
	ID string
	// Source is the CloudEvents source, the sink that wrote the claim.
	Source string
	// Type is the CloudEvents type, TypePrefix and the signal.
	Type string
	// Time the object was stored; zero if the claim has none.
	Time time.Time
	// Location of the store, see objectstorage.Store; with Key the object's
	// URI.
	Location string
	// Key of the object in the store.
	Key string
	// Size of the object in bytes.
	Size int64
	// SHA256 is the object's checksum, hex-encoded.
	SHA256 string
}

// Type returns the CloudEvents type of a claim for signal.
func Type(signal domain.Signal) string {
	return TypePrefix + string(signal)
}

// event is a claim in the CloudEvents JSON format.
type event struct {
	SpecVersion     string `json:"specversion"`
	ID              string `json:"id"`
	Source          string `json:"source"`
	Type            string `json:"type"`
	Time            string `json:"time,omitempty"`
	DataContentType string `json:"datacontenttype,omitempty"`
	DataRef         string `json:"dataref"`
	DataSize        int64  `json:"datasize"`
	DataSHA256      string `json:"datasha256"`
}

// Marshal returns the message body that stands for the object.
func Marshal(c Claim) []byte {
	e := event{
		SpecVersion:     SpecVersion,
		ID:              c.ID,
		Source:          c.Source,
		Type:            c.Type,
		DataContentType: contentType,
		DataRef:         c.Location + keyToRef(c.Key),
		DataSize:        c.Size,
		DataSHA256:      c.SHA256,
	}
	if !c.Time.IsZero() {
		e.Time = c.Time.UTC().Format(time.RFC3339Nano)
	}
	// A struct of strings and an integer always marshals.
	body, _ := json.Marshal(e)
	return body
}

// Unmarshal returns the claim in body, and false for a body that is no claim:
// one that does not start with '{'. An error wraps ErrInvalid.
func Unmarshal(body []byte) (Claim, bool, error) {
	if len(body) == 0 || body[0] != '{' {
		return Claim{}, false, nil
	}
	var e event
	if err := json.Unmarshal(body, &e); err != nil {
		return Claim{}, true, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	claim, err := e.claim()
	if err != nil {
		return Claim{}, true, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return claim, true, nil
}

func (e *event) claim() (Claim, error) {
	switch {
	case e.SpecVersion != SpecVersion:
		return Claim{}, fmt.Errorf("specversion %q, want %q", e.SpecVersion, SpecVersion)
	case e.ID == "" || e.Source == "" || e.Type == "":
		return Claim{}, errors.New("id, source and type must be set")
	case e.DataSize <= 0:
		return Claim{}, fmt.Errorf("datasize %d", e.DataSize)
	case len(e.DataSHA256) != hexSHA256Len:
		return Claim{}, fmt.Errorf("datasha256 %q", e.DataSHA256)
	}
	if e.DataContentType != "" {
		mediaType, _, err := mime.ParseMediaType(e.DataContentType)
		if err != nil || mediaType != contentType {
			return Claim{}, fmt.Errorf("datacontenttype %q, want %q", e.DataContentType, contentType)
		}
	}
	location, key, err := splitRef(e.DataRef)
	if err != nil {
		return Claim{}, err
	}
	c := Claim{
		ID: e.ID, Source: e.Source, Type: e.Type,
		Location: location, Key: key, Size: e.DataSize, SHA256: e.DataSHA256,
	}
	if e.Time != "" {
		if c.Time, err = time.Parse(time.RFC3339Nano, e.Time); err != nil {
			return Claim{}, fmt.Errorf("time: %w", err)
		}
	}
	return c, nil
}

// keyToRef returns an object key as the path of a URI: characters that a URI
// path may not hold, ':' and a leading '/' are percent-encoded.
func keyToRef(key string) string {
	var b strings.Builder
	b.Grow(len(key))
	for i := range len(key) {
		c := key[i]
		if keepInRef(c) && (c != '/' || i > 0) {
			b.WriteByte(c)
			continue
		}
		fmt.Fprintf(&b, "%%%02X", c)
	}
	return b.String()
}

// keepInRef reports whether c stands for itself in a dataref: an unreserved
// character, '/' or a sub-delimiter of RFC 3986, or '@'.
func keepInRef(c byte) bool {
	switch {
	case 'a' <= c && c <= 'z', 'A' <= c && c <= 'Z', '0' <= c && c <= '9':
		return true
	}
	return strings.IndexByte("-._~/!$&'()*+,;=@", c) >= 0
}

// splitRef returns the location and the key of a dataref, which must be an
// absolute URI of a bucket and an object, e.g. s3://bucket/key.
func splitRef(ref string) (string, string, error) {
	if ref == "" {
		return "", "", errors.New("dataref must be set")
	}
	u, err := url.Parse(ref)
	if err != nil {
		return "", "", fmt.Errorf("dataref: %w", err)
	}
	if u.Scheme == "" || u.Host == "" || u.User != nil || u.Port() != "" || u.Opaque != "" ||
		u.ForceQuery || u.RawQuery != "" || u.Fragment != "" || strings.Contains(ref, "#") ||
		len(u.Path) < 2 {
		return "", "", fmt.Errorf("dataref %q must be the URI of an object, e.g. s3://bucket/key", ref)
	}
	return u.Scheme + "://" + u.Host + "/", u.Path[1:], nil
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
