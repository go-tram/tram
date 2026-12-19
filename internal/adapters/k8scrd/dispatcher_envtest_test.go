// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
)

const (
	routersLabel = "depot.tram.io/routers"
	onlyMapper   = "only-mapper"
)

func depotRefs(depots ...string) []tramv1.DepotReference {
	refs := make([]tramv1.DepotReference, len(depots))
	for i, depot := range depots {
		refs[i] = tramv1.DepotReference{Name: depot}
	}
	return refs
}

func (c *cluster) createDepotLine(
	t *testing.T,
	namespace, name string,
	labels map[string]string,
	depots ...string,
) {
	t.Helper()
	line := &tramv1.Line{
		Namespace: namespace, Name: name, Labels: labels,
		Spec: tramv1.LineSpec{
			DepotRefs: depotRefs(depots...),
			Source: tramv1.Spec{
				Name: "in",
				Type: "otlp",
				Spec: &runtime.RawExtension{Raw: []byte(`{"http_port":4318}`)},
			},
			Sinks: []tramv1.ReceiverSpec{{Name: "out", Type: "debug", From: "in"}},
		},
	}
	require.NoError(t, c.admin.Create(t.Context(), line))
}

func (c *cluster) setDepotRefs(t *testing.T, namespace, name string, depots ...string) {
	t.Helper()
	var line tramv1.Line
	require.NoError(t, c.admin.Get(t.Context(), types.NamespacedName{Namespace: namespace, Name: name}, &line))
	base := line.DeepCopy()
	line.Spec.DepotRefs = depotRefs(depots...)
	require.NoError(t, c.admin.Patch(t.Context(), &line, client.MergeFrom(base)))
}

func (c *cluster) requireLabels(t *testing.T, namespace, name string, want map[string]string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var line tramv1.Line
		key := types.NamespacedName{Namespace: namespace, Name: name}
		assert.NoError(collect, c.admin.Get(t.Context(), key, &line))
		// The API server drops an empty label map.
		got := line.Labels
		if got == nil {
			got = map[string]string{}
		}
		assert.Equal(collect, want, got)
	}, eventuallyTimeout, pollInterval)
}

func runDispatcher(t *testing.T, opts k8scrd.DispatcherOptions) {
	t.Helper()
	m, err := k8scrd.NewDispatcher(k8scrd.DispatcherWithoutNameValidation(opts), testLogger(t))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
}

func TestDispatcherDerivesDepotLabels(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	ns := c.newNamespace(t)
	c.createDepotLine(t, ns, "mapped",
		map[string]string{"team": "telemetry", "depot.tram.io/old": ""}, "mapper", "routers")
	c.createDepotLine(t, ns, "unassigned", map[string]string{mapperLabel: ""})

	runDispatcher(t, k8scrd.DispatcherOptions{
		Kubeconfig:              c.adminKubeconfig(t),
		LeaderElection:          true,
		LeaderElectionNamespace: ns,
	})

	c.requireLabels(t, ns, "mapped",
		map[string]string{"team": "telemetry", mapperLabel: "", routersLabel: ""})
	c.requireLabels(t, ns, "unassigned", map[string]string{})

	c.setDepotRefs(t, ns, "mapped", "routers")
	c.requireLabels(t, ns, "mapped", map[string]string{"team": "telemetry", routersLabel: ""})

	// A depot label set by hand is removed, other labels stay.
	c.setLabels(t, ns, "mapped",
		map[string]string{"team": "platform", routersLabel: "yes", "depot.tram.io/rogue": ""})
	c.requireLabels(t, ns, "mapped", map[string]string{"team": "platform", routersLabel: ""})
}

func TestDepotsRunTheLinesThatReferToThem(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	ns := c.newNamespace(t)
	c.createDepotLine(t, ns, onlyMapper, nil, "mapper")
	c.createDepotLine(t, ns, "both", nil, "mapper", "routers")
	c.createDepotLine(t, ns, "none", nil)

	cfg := c.adminKubeconfig(t)
	runDispatcher(t, k8scrd.DispatcherOptions{Kubeconfig: cfg, Namespaces: []string{ns}})
	mapper, routers := newSyncCore(), newSyncCore()
	runOperator(t, mapper, k8scrd.Options{Kubeconfig: cfg, Namespaces: []string{ns}, Depot: "mapper"})
	runOperator(t, routers, k8scrd.Options{Kubeconfig: cfg, Namespaces: []string{ns}, Depot: "routers"})

	requireLines(t, mapper, ns+".only-mapper", ns+".both")
	requireLines(t, routers, ns+".both")
	c.requireActive(t, ns, onlyMapper)

	// Moving a Line to another depot stops it on the first and starts it on
	// the second.
	c.setDepotRefs(t, ns, onlyMapper, "routers")
	requireLines(t, mapper, ns+".both")
	requireLines(t, routers, ns+".both", ns+".only-mapper")
}

func TestDispatcherNeedsOnlyItsClusterRole(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	content, err := os.ReadFile(manifest("tram-dispatcher", "rbac", "dispatcher", roleFile))
	require.NoError(t, err)
	var role rbacv1.ClusterRole
	require.NoError(t, yaml.Unmarshal(content, &role))
	require.NoError(t, c.admin.Create(t.Context(), &role))

	const user = "tram-dispatcher"
	require.NoError(t, c.admin.Create(t.Context(), &rbacv1.ClusterRoleBinding{
		Name:     "tram-dispatcher",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}))

	ns := c.newNamespace(t)
	c.createDepotLine(t, ns, "s", nil, "mapper")

	runDispatcher(t, k8scrd.DispatcherOptions{
		Kubeconfig:              c.kubeconfig(t, envtest.User{Name: user}),
		LeaderElection:          true,
		LeaderElectionNamespace: ns,
	})
	c.requireLabels(t, ns, "s", map[string]string{mapperLabel: ""})
}

func TestLineRejectsInvalidDepotRefs(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	ns := c.newNamespace(t)

	tooMany := make([]string, 17)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("depot-%d", i)
	}
	tests := map[string][]string{
		"upper case":  {"Mapper"},
		"underscore":  {"mapper_v2"},
		"too long":    {strings.Repeat("a", 52)},
		"empty":       {""},
		"named twice": {"mapper", "mapper"},
		"too many":    tooMany,
	}
	i := 0
	for name, depots := range tests {
		i++
		line := &tramv1.Line{
			Namespace: ns, Name: fmt.Sprintf("s-%d", i),
			Spec: tramv1.LineSpec{
				DepotRefs: depotRefs(depots...),
				Source:    tramv1.Spec{Name: "in", Type: "generator"},
				Sinks:     []tramv1.ReceiverSpec{{Name: "out", Type: "debug", From: "in"}},
			},
		}
		err := c.admin.Create(t.Context(), line)
		assert.True(t, apierrors.IsInvalid(err), "%s: %v", name, err)
	}
}

func TestLineValidatesMetricLabels(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	ns := c.newNamespace(t)

	tooMany := map[string]string{}
	for i := range 17 {
		tooMany[fmt.Sprintf("label_%d", i)] = "x"
	}
	tests := map[string]struct {
		labels map[string]string
		valid  bool
	}{
		"valid":             {labels: map[string]string{"router_id": "r1", "_class": "shared"}, valid: true},
		"reserved":          {labels: map[string]string{"signal": "x"}},
		"dash":              {labels: map[string]string{"router-id": "x"}},
		"leading digit":     {labels: map[string]string{"1router": "x"}},
		"double underscore": {labels: map[string]string{"__name__": "x"}},
		"long value":        {labels: map[string]string{"router_id": strings.Repeat("a", 257)}},
		"too many":          {labels: tooMany},
	}
	i := 0
	for name, tc := range tests {
		i++
		line := &tramv1.Line{
			Namespace: ns, Name: fmt.Sprintf("m-%d", i),
			Spec: tramv1.LineSpec{
				Source:  tramv1.Spec{Name: "in", Type: "generator"},
				Sinks:   []tramv1.ReceiverSpec{{Name: "out", Type: "debug", From: "in"}},
				Metrics: &tramv1.MetricsSpec{Labels: tc.labels},
			},
		}
		err := c.admin.Create(t.Context(), line)
		if tc.valid {
			assert.NoError(t, err, name)
		} else {
			assert.True(t, apierrors.IsInvalid(err), "%s: %v", name, err)
		}
	}
}

// Without the dispatcher, nobody corrects depot labels: a depot runs only the
// Lines whose spec.depotRefs name it, whatever their labels.
func TestDepotIgnoresDepotLabelsSetByHand(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	ns := c.newNamespace(t)
	label := map[string]string{mapperLabel: ""}
	c.createDepotLine(t, ns, "by-hand", label)
	c.createDepotLine(t, ns, "referred", label, "mapper")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{Kubeconfig: c.adminKubeconfig(t), Namespaces: []string{ns}, Depot: "mapper"})
	requireLines(t, core, ns+".referred")

	// The reference goes, the stale label stays: the line stops.
	c.setDepotRefs(t, ns, "referred", "routers")
	requireLines(t, core)
}
