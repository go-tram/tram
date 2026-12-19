// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valueref_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/valueref"
)

func valueFrom(fields map[string]any) map[string]any {
	return map[string]any{"valueFrom": fields}
}

func secretKeyRef(fields any) map[string]any {
	return valueFrom(map[string]any{"secretKeyRef": fields})
}

func TestOf(t *testing.T) {
	t.Parallel()

	selector := map[string]any{"matchLabels": map[string]any{"app": "x"}}
	for name, tc := range map[string]struct {
		value any
		want  valueref.Ref
	}{
		"secret": {
			value: secretKeyRef(map[string]any{"name": "s", "key": "k"}),
			want:  valueref.Ref{Secret: &valueref.SecretKey{Name: "s", Key: "k"}},
		},
		"config maps": {
			value: valueFrom(map[string]any{"configMapSelector": selector}),
			want:  valueref.Ref{ConfigMaps: &valueref.ConfigMaps{Selector: selector}},
		},
		"config maps with merge": {
			value: valueFrom(map[string]any{"configMapSelector": selector, "merge": "union"}),
			want:  valueref.Ref{ConfigMaps: &valueref.ConfigMaps{Selector: selector, Merge: "union"}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, isRef, err := valueref.Of(tc.value)
			require.NoError(t, err)
			assert.True(t, isRef)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestOfIgnoresOtherShapes(t *testing.T) {
	t.Parallel()

	for name, value := range map[string]any{
		"string":            "valueFrom",
		"valueFrom string":  map[string]any{"valueFrom": "x"},
		"key next to it":    map[string]any{"valueFrom": map[string]any{"secretKeyRef": map[string]any{}}, "x": 1},
		"another kind":      valueFrom(map[string]any{"configMapKeyRef": map[string]any{"name": "c"}}),
		"two kinds":         valueFrom(map[string]any{"secretKeyRef": map[string]any{}, "merge": "union"}),
		"selector and more": valueFrom(map[string]any{"configMapSelector": map[string]any{}, "x": 1}),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, isRef, err := valueref.Of(value)
			require.NoError(t, err)
			assert.False(t, isRef)
		})
	}
}

func TestOfRejectsInvalidSecretKeyRefs(t *testing.T) {
	t.Parallel()

	for name, fields := range map[string]any{
		"not an object": "s",
		"no key":        map[string]any{"name": "s"},
		"no name":       map[string]any{"key": "k"},
		"empty name":    map[string]any{"name": "", "key": "k"},
		"extra field":   map[string]any{"name": "s", "key": "k", "optional": true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, isRef, err := valueref.Of(secretKeyRef(fields))
			require.ErrorIs(t, err, valueref.ErrInvalidSecretKeyRef)
			assert.True(t, isRef)
		})
	}
}

func TestReplace(t *testing.T) {
	t.Parallel()

	in := map[string]any{
		"url":   "http://o",
		"token": secretKeyRef(map[string]any{"name": "a", "key": "token"}),
		"list": []any{"x", map[string]any{
			"nested": secretKeyRef(map[string]any{"name": "b", "key": "key"}),
		}},
		"other": valueFrom(map[string]any{"configMapKeyRef": map[string]any{"name": "c"}}),
	}
	out, found, err := valueref.Replace(in, func(r valueref.Ref) (any, error) {
		return r.Secret.Name + "/" + r.Secret.Key, nil
	})
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, map[string]any{
		"url":   "http://o",
		"token": "a/token",
		"list":  []any{"x", map[string]any{"nested": "b/key"}},
		"other": in["other"],
	}, out)
	assert.Equal(t, secretKeyRef(map[string]any{"name": "a", "key": "token"}), in["token"],
		"the input is not modified")

	_, found, err = valueref.Replace(map[string]any{"url": "x"}, func(valueref.Ref) (any, error) {
		return nil, assert.AnError
	})
	require.NoError(t, err)
	assert.False(t, found)
}

func TestReplaceNamesThePath(t *testing.T) {
	t.Parallel()

	in := map[string]any{"headers": []any{"x", map[string]any{
		"auth": secretKeyRef(map[string]any{"name": "a", "key": "k"}),
	}}}
	_, found, err := valueref.Replace(in, func(valueref.Ref) (any, error) { return nil, assert.AnError })
	require.ErrorIs(t, err, assert.AnError)
	assert.True(t, found)
	assert.Contains(t, err.Error(), "headers: [1]: auth: ")

	in = map[string]any{"token": secretKeyRef(map[string]any{"name": "a"})}
	_, _, err = valueref.Replace(in, func(valueref.Ref) (any, error) { return "", nil })
	require.ErrorIs(t, err, valueref.ErrInvalidSecretKeyRef)
	assert.Contains(t, err.Error(), "token: ")
}
