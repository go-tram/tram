// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package catalog_test

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/catalog"
)

// TestReferenceIsCurrent rebuilds the reference from the Go specs and their
// comments and compares it with what `go generate` wrote: the embedded
// reference.json and the tables of COMPONENTS.md.
func TestReferenceIsCurrent(t *testing.T) {
	t.Chdir("../..")

	refs, err := catalog.Build()
	require.NoError(t, err, "every field of a spec needs a doc comment")

	embedded, err := catalog.References()
	require.NoError(t, err)
	want, err := json.Marshal(refs)
	require.NoError(t, err)
	got, err := json.Marshal(embedded)
	require.NoError(t, err)
	assert.JSONEq(t, string(want), string(got), "internal/catalog/reference.json is out of date: run task generate")

	markdown, err := os.ReadFile("COMPONENTS.md")
	require.NoError(t, err)
	updated, err := catalog.UpdateMarkdown(string(markdown), refs)
	require.NoError(t, err)
	assert.Equal(t, string(markdown), updated, "the tables of COMPONENTS.md are out of date: run task generate")
}

func TestReferenceCoversEveryComponent(t *testing.T) {
	t.Parallel()

	refs, err := catalog.References()
	require.NoError(t, err)
	byKey := map[string]catalog.Reference{}
	for _, r := range refs {
		byKey[r.Kind+"/"+r.Type] = r
	}
	for _, c := range catalog.Components() {
		ref, ok := byKey[string(c.Kind)+"/"+c.Type]
		require.True(t, ok, "%s %s has no reference", c.Kind, c.Type)
		assert.NotEmpty(t, ref.Schema)
		for _, d := range c.Drivers() {
			assert.Contains(
				t,
				string(ref.Schema),
				`"`+d+`"`,
				"the schema of %s %s lacks the driver %s",
				c.Kind,
				c.Type,
				d,
			)
		}
	}
}

func TestUpdateMarkdownNeedsTheMarkers(t *testing.T) {
	t.Parallel()

	refs := []catalog.Reference{{Kind: "sink", Type: "debug"}}
	_, err := catalog.UpdateMarkdown("# Components\n", refs)
	require.ErrorContains(t, err, "sink/debug")

	got, err := catalog.UpdateMarkdown("a\n<!-- reference: sink/debug -->\nold\n<!-- /reference -->\nb\n", refs)
	require.NoError(t, err)
	assert.Equal(t, "a\n<!-- reference: sink/debug -->\nIt takes no `spec`.\n<!-- /reference -->\nb\n", got)
}
