// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package static_test

import (
	"encoding/json"
	"log/slog"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/stage/valuemap/static"
)

func TestParse(t *testing.T) {
	t.Parallel()

	entries := static.Parse(map[string]static.Values{"b": {"y", "z", "y"}, "d": {}})
	assert.Equal(t, map[string][]string{"b": {"y", "z"}, "d": {}}, entries)
}

func TestValuesReadAStringOrAList(t *testing.T) {
	t.Parallel()

	for raw, want := range map[string]static.Values{
		`"x"`:        {"x"},
		`["x", "y"]`: {"x", "y"},
		`[]`:         {},
	} {
		var v static.Values
		require.NoError(t, json.Unmarshal([]byte(raw), &v), raw)
		assert.Equal(t, want, v, raw)
	}
	for _, raw := range []string{`1`, `["x", 1]`, `{"x": "y"}`} {
		var v static.Values
		require.ErrorIs(t, json.Unmarshal([]byte(raw), &v), static.ErrInvalidValue, raw)
	}
}

func TestTable(t *testing.T) {
	t.Parallel()

	tbl, err := static.New(validator.New()).Open(
		map[string]any{"table": map[string]any{"a": "x", "b": []any{"y", "z"}, "c": []any{}}},
		slog.New(slog.DiscardHandler),
	)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tbl.Close()) })

	select {
	case <-tbl.Ready():
	default:
		t.Fatal("a static table is ready at once")
	}
	values, ok := tbl.Lookup("b")
	assert.True(t, ok)
	assert.Equal(t, []string{"y", "z"}, values)
	_, ok = tbl.Lookup("c")
	assert.False(t, ok, "an empty list is no entry")
	_, ok = tbl.Lookup("missing")
	assert.False(t, ok)

	stats := tbl.Stats()
	assert.Equal(t, 3, stats.Keys)
	assert.Equal(t, 3, stats.Values)
	assert.True(t, stats.Connected)
	assert.False(t, stats.Synced.IsZero())
}
