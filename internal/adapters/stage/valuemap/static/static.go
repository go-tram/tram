// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package static is the static driver of the value map stage: the table is
// part of the spec, embedded or read from a JSON file, and fixed while the
// stage runs.
package static

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/invopop/jsonschema"

	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
)

const Name = "static"

var (
	// ErrReadingTableRef is a file table_ref points to that cannot be read or
	// holds no valid JSON object.
	ErrReadingTableRef = errors.New("failed to read the table file")
	// ErrInvalidValue is a table value that is neither a string nor a list of
	// strings.
	ErrInvalidValue = errors.New("a table value must be a string or a list of strings")
)

// Spec holds the options of the static driver.
type Spec struct {
	// Embedded lookup table: a source value maps to a target value or a list of
	// target values, e.g. `{"tenant-a": ["router-1", "router-2"]}`; a single
	// string is a list of one. In a Kubernetes `Stream` resource, the table can
	// come from config maps selected by label, which keeps large tables out of
	// the resource; see Config Maps.
	Table map[string]Values `json:"table,omitempty" validate:"required_without=TableRef,excluded_with=TableRef"`
	// Path to a JSON file that holds the lookup table as an object of the same
	// form as `table`. Read once when the stage is created; an unreadable file or
	// invalid JSON is rejected. Exactly one of `table` and `table_ref` has to be
	// set.
	TableRef string `json:"table_ref,omitempty" validate:"required_without=Table,excluded_with=Table"`
}

// Values are the target values of a source value: a list of strings, or a
// single string as a list of one.
type Values []string

// UnmarshalJSON reads a string or a list of strings.
func (v *Values) UnmarshalJSON(data []byte) error {
	var single string
	if err := json.Unmarshal(data, &single); err == nil {
		*v = Values{single}
		return nil
	}
	var list []string
	if err := json.Unmarshal(data, &list); err != nil {
		return ErrInvalidValue
	}
	*v = list
	return nil
}

// JSONSchema describes Values for the component reference: a string or a
// list of strings.
func (Values) JSONSchema() *jsonschema.Schema {
	return &jsonschema.Schema{OneOf: []*jsonschema.Schema{
		{Type: "string"},
		{Type: "array", Items: &jsonschema.Schema{Type: "string"}},
	}}
}

// Driver opens static tables.
type Driver struct {
	validator *validator.Validate
}

var _ table.Driver = (*Driver)(nil)

func New(validator *validator.Validate) *Driver {
	return &Driver{validator: validator}
}

// Open reads the table from the options.
func (d *Driver) Open(opts map[string]any, _ *slog.Logger) (table.Table, error) {
	spec, err := domain.ParseSpec(opts, new(Spec))
	if err != nil {
		return nil, err
	}
	if err = d.validator.Struct(spec); err != nil {
		return nil, err
	}
	raw := spec.Table
	if raw == nil {
		if raw, err = readTable(spec.TableRef); err != nil {
			return nil, err
		}
	}
	return newTable(Parse(raw)), nil
}

// readTable reads the JSON lookup table path points to. The file is read once
// when the stage is created; a change to it needs a stream update with a
// changed spec.
func readTable(path string) (map[string]Values, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, errors.Join(ErrReadingTableRef, fmt.Errorf("failed to read file: %w", err))
	}
	var raw map[string]Values
	if err = json.Unmarshal(data, &raw); err != nil {
		if errors.Is(err, ErrInvalidValue) {
			return nil, err
		}
		return nil, errors.Join(ErrReadingTableRef, fmt.Errorf("invalid JSON: %w", err))
	}
	return raw, nil
}

// Parse turns a table into lists without duplicates, in the order of their
// first appearance.
func Parse(raw map[string]Values) map[string][]string {
	entries := make(map[string][]string, len(raw))
	for key, values := range raw {
		entries[key] = dedupe(values)
	}
	return entries
}

func dedupe(values []string) []string {
	out := make([]string, 0, len(values))
	for _, v := range values {
		if !slices.Contains(out, v) {
			out = append(out, v)
		}
	}
	return out
}

// staticTable never changes, so it needs no lock.
type staticTable struct {
	entries map[string][]string
	values  int
	ready   chan struct{}
}

func newTable(entries map[string][]string) *staticTable {
	values := 0
	for _, v := range entries {
		values += len(v)
	}
	ready := make(chan struct{})
	close(ready)
	return &staticTable{entries: entries, values: values, ready: ready}
}

func (t *staticTable) Start() {}

func (t *staticTable) Ready() <-chan struct{} { return t.ready }

func (t *staticTable) Lookup(key string) ([]string, bool) {
	values := t.entries[key]
	return values, len(values) > 0
}

// Stats reports the table as always current: it is the spec.
func (t *staticTable) Stats() table.Stats {
	return table.Stats{Keys: len(t.entries), Values: t.values, Synced: time.Now(), Connected: true}
}

func (t *staticTable) Close() error { return nil }
