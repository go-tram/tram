// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sealed

import (
	"errors"
	"fmt"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

var (
	// ErrConflict is a field of a bundle that is present on the entry
	// already, so restoring it would overwrite a value.
	ErrConflict = errors.New("field of the bundle is set on the entry already")
	// ErrTargetPresent is an entry that carries the target attribute before
	// it is encrypted, e.g. one that is encrypted already.
	ErrTargetPresent = errors.New("entry has the target attribute already")
)

// Bundle is what an entry's listed fields are while they are encrypted. A
// field the entry does not have is not in the bundle; an empty bundle is
// still sealed, so the target does not tell whether an entry had any.
//
// Its plaintext is the OTLP JSON encoding of its values, so a decrypted
// bundle can be read without protobuf tools:
//
//	{"body": {"stringValue": "…"}, "attributes": [{"key": "…", "value": {…}}]}
type Bundle struct {
	Body       *commonpb.AnyValue
	Attributes []*commonpb.KeyValue
}

// Take moves the listed fields of an entry into a bundle. It returns the
// entry's remaining attributes and body; attrs is not modified. An entry that
// has the target attribute already is refused.
func Take(
	fields Fields,
	target string,
	attrs []*commonpb.KeyValue,
	body *commonpb.AnyValue,
) (Bundle, []*commonpb.KeyValue, *commonpb.AnyValue, error) {
	var bundle Bundle
	rest := make([]*commonpb.KeyValue, 0, len(attrs)+1)
	for _, attr := range attrs {
		if attr.GetKey() == target {
			return Bundle{}, nil, nil, fmt.Errorf("%w: %s", ErrTargetPresent, target)
		}
		if _, listed := fields.Attributes[attr.GetKey()]; listed {
			bundle.Attributes = append(bundle.Attributes, attr)
			continue
		}
		rest = append(rest, attr)
	}
	if fields.Body && body != nil {
		bundle.Body = body
		body = nil
	}
	return bundle, rest, body, nil
}

// Restore puts the fields of a bundle back on an entry whose target
// attribute was removed. A field the entry has already is a conflict;
// nothing is overwritten.
func (b Bundle) Restore(
	attrs []*commonpb.KeyValue,
	body *commonpb.AnyValue,
) ([]*commonpb.KeyValue, *commonpb.AnyValue, error) {
	if b.Body != nil {
		if body != nil {
			return nil, nil, fmt.Errorf("%w: body", ErrConflict)
		}
		body = b.Body
	}
	if len(b.Attributes) == 0 {
		return attrs, body, nil
	}
	present := make(map[string]struct{}, len(attrs))
	for _, attr := range attrs {
		present[attr.GetKey()] = struct{}{}
	}
	out := make([]*commonpb.KeyValue, len(attrs), len(attrs)+len(b.Attributes))
	copy(out, attrs)
	for _, attr := range b.Attributes {
		if _, dup := present[attr.GetKey()]; dup {
			return nil, nil, fmt.Errorf("%w: attributes[%q]", ErrConflict, attr.GetKey())
		}
		present[attr.GetKey()] = struct{}{}
		out = append(out, attr)
	}
	return out, body, nil
}

// bundleSizeHint is the capacity Marshal starts with, enough for a body and
// a few attributes of usual size.
const bundleSizeHint = 256

// Marshal returns the bundle as OTLP JSON.
func (b Bundle) Marshal() ([]byte, error) {
	out := make([]byte, 0, bundleSizeHint)
	out = append(out, '{')
	var err error
	if b.Body != nil {
		out = append(out, `"body":`...)
		if out, err = appendAnyValue(out, b.Body); err != nil {
			return nil, fmt.Errorf("marshal body: %w", err)
		}
	}
	if len(b.Attributes) > 0 {
		if b.Body != nil {
			out = append(out, ',')
		}
		out = append(out, `"attributes":[`...)
		for i, attr := range b.Attributes {
			if i > 0 {
				out = append(out, ',')
			}
			if out, err = appendKeyValue(out, attr); err != nil {
				return nil, fmt.Errorf("marshal attribute %s: %w", attr.GetKey(), err)
			}
		}
		out = append(out, ']')
	}
	return append(out, '}'), nil
}

// UnmarshalBundle reads a bundle from its OTLP JSON.
func UnmarshalBundle(raw []byte) (Bundle, error) {
	d := decoder{data: raw}
	b, err := d.bundle()
	if err != nil {
		return Bundle{}, fmt.Errorf("%w: bundle: %w", ErrMalformed, err)
	}
	return b, nil
}
