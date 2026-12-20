// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package catalog_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/go-tram/tram/internal/catalog"
)

// Every metric group a component declares has a description for the UI.
func TestEveryMetricGroupIsDescribed(t *testing.T) {
	t.Parallel()
	with := map[string]int{}
	for _, c := range catalog.Components() {
		for _, g := range catalog.MetricGroups(c.Kind, c.Type) {
			assert.NotEmpty(t, g.Description, "%s %s: group %s", c.Kind, c.Type, g.Name)
			with[string(c.Kind)+" "+c.Type]++
		}
	}
	assert.Equal(t, map[string]int{
		"source broker": 3, "sink broker": 3, "sink object_storage": 3,
		"stage sequence": 3, "stage sequence_check": 2, "stage transform": 1, "stage value_map": 2,
	}, with)
}

func TestMetricGroupsOfTheSequenceCheckAreOnByDefault(t *testing.T) {
	t.Parallel()
	for _, g := range catalog.MetricGroups("stage", "sequence_check") {
		assert.True(t, g.Default, g.Name)
	}
	for _, g := range catalog.MetricGroups("stage", "sequence") {
		assert.False(t, g.Default, g.Name)
	}
	for _, g := range catalog.MetricGroups("sink", "broker") {
		assert.Equal(t, "claim_check", g.Requires, g.Name)
	}
	assert.Empty(t, catalog.MetricGroups("stage", "batch"))
}
