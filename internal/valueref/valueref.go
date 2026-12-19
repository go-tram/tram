// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package valueref finds the references in a component spec that stand for a
// value kept elsewhere:
//
//	{"valueFrom": {"secretKeyRef": {"name": ..., "key": ...}}}
//	{"valueFrom": {"configMapSelector": {...}, "merge": ...}}
//
// "merge" is optional. An object with a valueFrom key of another shape is no
// reference and stays as it is. Resolving a reference is up to the caller:
// the dispatcher reads the namespace of the line, a local test run a file.
package valueref

import (
	"errors"
	"fmt"
)

const (
	valueFromKey         = "valueFrom"
	secretKeyRefKey      = "secretKeyRef"
	configMapSelectorKey = "configMapSelector"
	mergeKey             = "merge"
)

// ErrInvalidSecretKeyRef is a secretKeyRef without exactly a name and a key.
var ErrInvalidSecretKeyRef = errors.New("invalid secret reference")

// Ref is a reference: exactly one of its fields is set.
type Ref struct {
	Secret     *SecretKey
	ConfigMaps *ConfigMaps
}

// SecretKey names a key of a secret.
type SecretKey struct {
	Name string
	Key  string
}

// ConfigMaps selects config maps whose data, merged, is the value. Selector
// and Merge are as written in the spec, nil if Merge is absent; their meaning
// is up to the resolver.
type ConfigMaps struct {
	Selector any
	Merge    any
}

// Of reports whether value is a reference. A reference with an invalid
// secretKeyRef is one, with an error.
func Of(value any) (Ref, bool, error) {
	object, ok := value.(map[string]any)
	if !ok || len(object) != 1 {
		return Ref{}, false, nil
	}
	valueFrom, ok := object[valueFromKey].(map[string]any)
	if !ok {
		return Ref{}, false, nil
	}
	if selector, isSelector := valueFrom[configMapSelectorKey]; isSelector {
		merge, hasMerge := valueFrom[mergeKey]
		if len(valueFrom) > 2 || (len(valueFrom) == 2 && !hasMerge) {
			return Ref{}, false, nil
		}
		return Ref{ConfigMaps: &ConfigMaps{Selector: selector, Merge: merge}}, true, nil
	}
	if selector, isSecret := valueFrom[secretKeyRefKey]; isSecret && len(valueFrom) == 1 {
		secret, err := secretKeyOf(selector)
		return Ref{Secret: secret}, true, err
	}
	return Ref{}, false, nil
}

func secretKeyOf(selector any) (*SecretKey, error) {
	fields, ok := selector.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: secretKeyRef is not an object", ErrInvalidSecretKeyRef)
	}
	name, _ := fields["name"].(string)
	key, _ := fields["key"].(string)
	if name == "" || key == "" || len(fields) != 2 {
		return nil, fmt.Errorf("%w: secretKeyRef needs exactly a name and a key", ErrInvalidSecretKeyRef)
	}
	return &SecretKey{Name: name, Key: key}, nil
}

// Replace returns a copy of value in which replace has replaced every
// reference, and whether there were any. value is not modified. An error
// names the path to the reference, never a resolved value.
func Replace(value any, replace func(Ref) (any, error)) (any, bool, error) {
	r, isRef, err := Of(value)
	if err != nil {
		return nil, true, err
	}
	if isRef {
		replaced, replaceErr := replace(r)
		return replaced, true, replaceErr
	}

	switch v := value.(type) {
	case map[string]any:
		return replaceMap(v, replace)
	case []any:
		return replaceList(v, replace)
	default:
		return value, false, nil
	}
}

func replaceMap(in map[string]any, replace func(Ref) (any, error)) (any, bool, error) {
	out := make(map[string]any, len(in))
	var found bool
	for key, item := range in {
		replaced, itemFound, err := Replace(item, replace)
		if err != nil {
			return nil, true, fmt.Errorf("%s: %w", key, err)
		}
		found = found || itemFound
		out[key] = replaced
	}
	return out, found, nil
}

func replaceList(in []any, replace func(Ref) (any, error)) (any, bool, error) {
	out := make([]any, len(in))
	var found bool
	for i, item := range in {
		replaced, itemFound, err := Replace(item, replace)
		if err != nil {
			return nil, true, fmt.Errorf("[%d]: %w", i, err)
		}
		found = found || itemFound
		out[i] = replaced
	}
	return out, found, nil
}
