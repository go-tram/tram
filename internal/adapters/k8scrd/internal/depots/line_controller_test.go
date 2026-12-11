// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/depots"
)

const mapperLabel = "depot.tram.io/mapper"

const namespace = "telemetry"

func lineKey() types.NamespacedName {
	return types.NamespacedName{Namespace: namespace, Name: "resource-to-router-audit"}
}

func newLineReconciler(t *testing.T, objs ...client.Object) (*depots.LineReconciler, client.Client) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, tramv1.AddToScheme(scheme))
	require.NoError(t, tramv1alpha1.AddToScheme(scheme))
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&tramv1.Line{}).Build()
	return &depots.LineReconciler{Client: c}, c
}

func line(labels map[string]string, depotNames ...string) *tramv1.Line {
	s := &tramv1.Line{}
	s.Namespace, s.Name, s.Labels, s.Generation = lineKey().Namespace, lineKey().Name, labels, 3
	for _, depot := range depotNames {
		s.Spec.DepotRefs = append(s.Spec.DepotRefs, tramv1.DepotReference{Name: depot})
	}
	return s
}

func depot(name string) *tramv1alpha1.Depot {
	e := &tramv1alpha1.Depot{}
	e.Namespace, e.Name = namespace, name
	return e
}

func reconcileLine(t *testing.T, r *depots.LineReconciler) {
	t.Helper()
	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: lineKey()})
	require.NoError(t, err)
}

func getLine(t *testing.T, c client.Client) *tramv1.Line {
	t.Helper()
	var s tramv1.Line
	require.NoError(t, c.Get(t.Context(), lineKey(), &s))
	return &s
}

func TestLineReconcileDerivesDepotLabels(t *testing.T) {
	t.Parallel()

	r, c := newLineReconciler(t, line(
		map[string]string{"team": "telemetry", "depot.tram.io/old": "", mapperLabel: "yes"},
		"mapper", "mapper-v2",
	))
	reconcileLine(t, r)

	assert.Equal(t, map[string]string{
		"team":                    "telemetry",
		mapperLabel:               "",
		"depot.tram.io/mapper-v2": "",
	}, getLine(t, c).Labels)
}

func TestLineReconcileRemovesDepotLabelsWithoutReferences(t *testing.T) {
	t.Parallel()

	r, c := newLineReconciler(t, line(map[string]string{mapperLabel: "", "team": "telemetry"}))
	reconcileLine(t, r)

	s := getLine(t, c)
	assert.Equal(t, map[string]string{"team": "telemetry"}, s.Labels)
	assert.Empty(t, s.Status.Depots)
}

func TestLineReconcileLeavesMatchingLineAlone(t *testing.T) {
	t.Parallel()

	r, c := newLineReconciler(
		t,
		line(map[string]string{mapperLabel: ""}, "mapper"),
		depot("mapper"),
	)
	reconcileLine(t, r)
	before := getLine(t, c).ResourceVersion
	reconcileLine(t, r)

	assert.Equal(t, before, getLine(t, c).ResourceVersion, "a Line whose labels and status match is not patched")
}

func TestLineReconcileReportsWhetherDepotsExist(t *testing.T) {
	t.Parallel()

	r, c := newLineReconciler(t, line(nil, "mapper", "missing"), depot("mapper"))
	reconcileLine(t, r)

	s := getLine(t, c)
	require.Len(t, s.Status.Depots, 2)

	assert.Equal(t, "mapper", s.Status.Depots[0].Name)
	found := meta.FindStatusCondition(s.Status.Depots[0].Conditions, tramv1.ConditionAccepted)
	require.NotNil(t, found)
	assert.Equal(t, metav1.ConditionTrue, found.Status)
	assert.Equal(t, "DepotFound", found.Reason)
	assert.Equal(t, int64(3), found.ObservedGeneration)

	assert.Equal(t, "missing", s.Status.Depots[1].Name)
	missing := meta.FindStatusCondition(s.Status.Depots[1].Conditions, tramv1.ConditionAccepted)
	require.NotNil(t, missing)
	assert.Equal(t, metav1.ConditionFalse, missing.Status)
	assert.Equal(t, "DepotNotFound", missing.Reason)

	// Once the Depot exists, the Line is accepted, keeping the first
	// entry's transition time.
	require.NoError(t, c.Create(t.Context(), depot("missing")))
	reconcileLine(t, r)
	s2 := getLine(t, c)
	assert.Equal(t, metav1.ConditionTrue,
		meta.FindStatusCondition(s2.Status.Depots[1].Conditions, tramv1.ConditionAccepted).Status)
	assert.Equal(t, found.LastTransitionTime.Unix(),
		meta.FindStatusCondition(s2.Status.Depots[0].Conditions, tramv1.ConditionAccepted).LastTransitionTime.Unix())
}

func TestLineReconcileDropsStatusOfRemovedReferences(t *testing.T) {
	t.Parallel()

	r, c := newLineReconciler(t, line(nil, "mapper", "routers"), depot("mapper"))
	reconcileLine(t, r)

	s := getLine(t, c)
	base := s.DeepCopy()
	s.Spec.DepotRefs = s.Spec.DepotRefs[:1]
	require.NoError(t, c.Patch(t.Context(), s, client.MergeFrom(base)))
	reconcileLine(t, r)

	depotStatus := getLine(t, c).Status.Depots
	require.Len(t, depotStatus, 1)
	assert.Equal(t, "mapper", depotStatus[0].Name)
}

func TestLineReconcileIgnoresMissingLine(t *testing.T) {
	t.Parallel()

	r, _ := newLineReconciler(t)
	reconcileLine(t, r)
}
