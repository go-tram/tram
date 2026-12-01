// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"maps"
	"slices"
	"testing"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/crypto/stackitkms"
	"github.com/go-tram/tram/internal/adapters/stage/encryption"
	"github.com/go-tram/tram/internal/catalog"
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
		schema := compileSchema(t, c)
		for driverName, spec := range specs {
			t.Run(string(c.Kind)+"/"+c.Type+"/"+driverName, func(t *testing.T) {
				t.Parallel()
				resolved := resolveSecrets(spec)
				// The schema the UI completes and validates with accepts what
				// the component accepts.
				require.NoError(t, schema.Validate(asJSON(t, resolved)), "the schema refuses the example")
				if c.Type == encryption.Type && driverName == stackitkms.Name {
					t.Skip("the encryption stage wraps a data key with STACKIT KMS when it starts")
				}
				require.NoError(t, check(c, resolved))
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

// compileSchema compiles the JSON Schema of the component reference of c.
func compileSchema(t *testing.T, c component) *jsonschema.Schema {
	t.Helper()
	refs, err := catalog.References()
	require.NoError(t, err)
	for _, ref := range refs {
		if ref.Kind != string(c.Kind) || ref.Type != c.Type {
			continue
		}
		doc, unmarshalErr := jsonschema.UnmarshalJSON(bytes.NewReader(ref.Schema))
		require.NoError(t, unmarshalErr)
		compiler := jsonschema.NewCompiler()
		require.NoError(t, compiler.AddResource("spec.json", doc))
		schema, compileErr := compiler.Compile("spec.json")
		require.NoError(t, compileErr)
		return schema
	}
	t.Fatalf("%s %s has no reference", c.Kind, c.Type)
	return nil
}

// asJSON turns a spec into what the schema validator reads: the values of
// encoding/json. No spec is an empty one.
func asJSON(t *testing.T, spec map[string]any) any {
	t.Helper()
	if spec == nil {
		spec = map[string]any{}
	}
	data, err := json.Marshal(spec)
	require.NoError(t, err)
	value, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	require.NoError(t, err)
	return value
}

// TestSchemasRefuseUnknownFields checks that the schemas catch what the
// strict parsing of a spec refuses, e.g. a misspelled field.
func TestSchemasRefuseUnknownFields(t *testing.T) {
	t.Parallel()

	for _, c := range components() {
		if c.Type != "otlp" || c.Kind != "sink" {
			continue
		}
		schema := compileSchema(t, c)
		require.NoError(t, schema.Validate(asJSON(t, map[string]any{"url": "http://collector:4318"})))
		require.Error(t, schema.Validate(asJSON(t, map[string]any{"url": "http://collector:4318", "urll": "x"})))
		require.Error(t, schema.Validate(asJSON(t, map[string]any{"insecure": "yes"})), "a string is no bool")
	}
}
