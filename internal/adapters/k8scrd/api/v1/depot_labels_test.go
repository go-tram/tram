// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package v1_test

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
)

const mapperLabel = "depot.tram.io/mapper"

func refs(names ...string) []tramv1.DepotReference {
	out := make([]tramv1.DepotReference, len(names))
	for i, name := range names {
		out[i] = tramv1.DepotReference{Name: name}
	}
	return out
}

func TestWithDepotLabels(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		labels map[string]string
		refs   []tramv1.DepotReference
		want   map[string]string
	}{
		{
			name: "no labels and no references",
			want: map[string]string{},
		},
		{
			name: "adds a label per reference",
			refs: refs("mapper", "routers"),
			want: map[string]string{mapperLabel: "", "depot.tram.io/routers": ""},
		},
		{
			name:   "keeps other labels",
			labels: map[string]string{"team": "telemetry", "tram.io/validation": "true"},
			refs:   refs("mapper"),
			want: map[string]string{
				"team": "telemetry", "tram.io/validation": "true", mapperLabel: "",
			},
		},
		{
			name: "drops depot labels no reference names",
			labels: map[string]string{
				"depot.tram.io/old": "",
				mapperLabel:         "",
				"team":              "telemetry",
			},
			refs: refs("mapper"),
			want: map[string]string{mapperLabel: "", "team": "telemetry"},
		},
		{
			name:   "resets the value of a depot label set by hand",
			labels: map[string]string{mapperLabel: "yes"},
			refs:   refs("mapper"),
			want:   map[string]string{mapperLabel: ""},
		},
		{
			name:   "drops all depot labels without references",
			labels: map[string]string{mapperLabel: "", "team": "telemetry"},
			want:   map[string]string{"team": "telemetry"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			before := maps.Clone(tt.labels)

			assert.Equal(t, tt.want, tramv1.WithDepotLabels(tt.labels, tt.refs))
			assert.Equal(t, before, tt.labels, "the input is not modified")
		})
	}
}
