// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
)

const mapperLabel = "depot.tram.io/mapper"

func TestCacheOptionsWithoutLimitsWatchesEverything(t *testing.T) {
	t.Parallel()

	opts, err := k8scrd.CacheOptions(k8scrd.Options{})
	require.NoError(t, err)
	assert.Nil(t, opts.DefaultNamespaces)
	assert.Nil(t, opts.DefaultLabelSelector)
}

func TestCacheOptionsLimitsNamespaces(t *testing.T) {
	t.Parallel()

	opts, err := k8scrd.CacheOptions(k8scrd.Options{Namespaces: []string{"a", "b"}})
	require.NoError(t, err)
	assert.Len(t, opts.DefaultNamespaces, 2)
	assert.Contains(t, opts.DefaultNamespaces, "a")
	assert.Contains(t, opts.DefaultNamespaces, "b")
}

func TestCacheOptionsRejectsEmptyNamespace(t *testing.T) {
	t.Parallel()

	_, err := k8scrd.CacheOptions(k8scrd.Options{Namespaces: []string{"a", ""}})
	require.ErrorIs(t, err, k8scrd.ErrEmptyNamespace)
}

func TestCacheOptionsDepotSelectsItsLines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		labels labels.Set
		want   bool
	}{
		{"line of the depot", labels.Set{mapperLabel: ""}, true},
		{"depot label with any value", labels.Set{mapperLabel: "yes"}, true},
		{"line of the depot and another",
			labels.Set{mapperLabel: "", "depot.tram.io/routers": ""}, true},
		{"line of another depot", labels.Set{"depot.tram.io/routers": ""}, false},
		{"line without depot", labels.Set{"team": "telemetry"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := k8scrd.CacheOptions(k8scrd.Options{Depot: "mapper"})
			require.NoError(t, err)
			assert.Equal(t, tt.want, opts.DefaultLabelSelector.Matches(tt.labels))
			assert.Contains(t, opts.ByObject, client.Object(&metav1.PartialObjectMetadata{
				APIVersion: "v1", Kind: "Secret",
			}), "secrets are watched without the depot's label")
		})
	}
}

func TestCacheOptionsRejectsInvalidDepot(t *testing.T) {
	t.Parallel()

	for _, depot := range []string{"Mapper", "mapper_v2", "-mapper", strings.Repeat("a", 64)} {
		_, err := k8scrd.CacheOptions(k8scrd.Options{Depot: depot})
		require.ErrorIs(t, err, k8scrd.ErrInvalidDepot, depot)
	}
}
