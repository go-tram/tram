// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	tram "github.com/go-tram/tram"
	"github.com/go-tram/tram/internal/adapters/crypto/stackitkms"
	"github.com/go-tram/tram/internal/adapters/stage/encryption"
	"github.com/go-tram/tram/internal/componentdoc"
)

// TestUIExamplesAreValid checks that the stream builder starts every
// component with a valid spec, with each of its drivers: the builder swaps
// the options under the driver's name when the user picks another driver.
func TestUIExamplesAreValid(t *testing.T) {
	t.Parallel()

	check := componentChecker(t)
	examples, err := uiExamples()
	require.NoError(t, err)
	for _, c := range components() {
		example, ok := examples[c.Kind][c.Type]
		require.True(t, ok, "%s %s has no example", c.Kind, c.Type)
		require.ElementsMatch(t, c.Drivers, slices.Collect(maps.Keys(example.Drivers)),
			"%s %s needs options for each driver", c.Kind, c.Type)

		specs := map[string]map[string]any{"": example.Spec}
		for name, options := range example.Drivers {
			spec := deepCopy(t, example.Spec)
			delete(spec, spec["driver"].(string))
			spec["driver"] = name
			spec[name] = deepCopy(t, options)
			specs[name] = spec
		}
		for driverName, spec := range specs {
			t.Run(string(c.Kind)+"/"+c.Type+"/"+driverName, func(t *testing.T) {
				t.Parallel()
				if c.Type == encryption.Type && driverName == stackitkms.Name {
					t.Skip("the encryption stage wraps a data key with STACKIT KMS when it starts")
				}
				require.NoError(t, check(c, resolveSecrets(spec)))
			})
		}
	}
}

func deepCopy(t *testing.T, value map[string]any) map[string]any {
	t.Helper()
	if value == nil {
		return nil
	}
	data, err := json.Marshal(value)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(data, &out))
	return out
}

// resolveSecrets replaces the references to secrets with a value, as the
// operator does, here a valid key of the local crypto driver.
func resolveSecrets(value map[string]any) map[string]any {
	key := base64.StdEncoding.EncodeToString(make([]byte, 32))
	var resolve func(any) any
	resolve = func(v any) any {
		switch v := v.(type) {
		case map[string]any:
			if _, ok := v["valueFrom"]; ok {
				return key
			}
			for k, item := range v {
				v[k] = resolve(item)
			}
		case []any:
			for i, item := range v {
				v[i] = resolve(item)
			}
		}
		return v
	}
	if value == nil {
		return nil
	}
	return resolve(value).(map[string]any)
}

// TestComponentsAreDocumented checks that COMPONENTS.md has a field table for
// every component with a spec, and for each driver that has options, so the
// UI can show them.
func TestComponentsAreDocumented(t *testing.T) {
	t.Parallel()

	docs := componentdoc.Parse(tram.ComponentsMarkdown)
	examples, err := uiExamples()
	require.NoError(t, err)
	for _, c := range components() {
		example := examples[c.Kind][c.Type]
		if len(example.Spec) == 0 {
			continue
		}
		doc := docs[string(c.Kind)][c.Type]
		assert.NotEmpty(t, doc.Fields, "COMPONENTS.md documents no fields of the %s %s", c.Kind, c.Type)
		for field := range example.Spec {
			documented := slices.ContainsFunc(doc.Fields, func(f componentdoc.Field) bool { return f.Name == field })
			if slices.Contains(c.Drivers, field) {
				// The options of a driver: in a table of their own or a row of
				// the component's, unless the driver has none.
				assert.True(t, documented || len(doc.Drivers[field]) > 0 || len(example.Drivers[field]) == 0,
					"COMPONENTS.md documents no options of the driver %s of the %s %s", field, c.Kind, c.Type)
				continue
			}
			assert.True(t, documented,
				"COMPONENTS.md does not document the field %s of the %s %s", field, c.Kind, c.Type)
		}
	}
}
