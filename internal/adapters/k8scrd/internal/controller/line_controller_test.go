// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package controller_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/controller"
	"github.com/go-tram/tram/internal/core/domain"
)

const defaultLine = "default.s"

type fakeCore struct {
	lines    map[string]domain.LineSpec
	resolved map[string]domain.LineSpec
	upserts  int
}

func (c *fakeCore) UpsertLine(ctx context.Context, s domain.LineSpec) (*domain.LineSpec, error) {
	return c.UpsertResolvedLine(ctx, s, s)
}

func (c *fakeCore) UpsertResolvedLine(_ context.Context, s, resolved domain.LineSpec) (*domain.LineSpec, error) {
	c.upserts++
	c.lines[s.Name] = s
	c.resolved[s.Name] = resolved
	return &s, nil
}

func (c *fakeCore) PlanLine(_ context.Context, s, _ domain.LineSpec) (*domain.LinePlan, error) {
	return &domain.LinePlan{Line: s.Name, Action: domain.LinePlanActionRebuild}, nil
}

func (c *fakeCore) DeleteLine(_ context.Context, name string) error {
	if _, ok := c.lines[name]; !ok {
		return domain.ErrLineNotFound
	}
	delete(c.lines, name)
	return nil
}

func (c *fakeCore) GetLine(_ context.Context, name string) (*domain.LineSpec, error) {
	s, ok := c.lines[name]
	if !ok {
		return nil, domain.ErrLineNotFound
	}
	return &s, nil
}

func (c *fakeCore) GetLines(context.Context) ([]domain.LineSpec, error) { return nil, nil }

func (c *fakeCore) Watch(context.Context, chan domain.LineSpecWatchEvent) error { return nil }

func newLine(namespace string) *tramv1.Line {
	return &tramv1.Line{
		Namespace: namespace, Name: "s",
		Spec: tramv1.LineSpec{
			Source: tramv1.Spec{
				Name: "in",
				Type: "otlp",
				Spec: &runtime.RawExtension{Raw: []byte(`{"http_port":4318}`)},
			},
			Sinks: []tramv1.ReceiverSpec{{
				Name: "out",
				Type: "nats",
				From: "in",
				Spec: &runtime.RawExtension{Raw: []byte(`{"subject":{"register":["a.>"]}}`)},
			}},
		},
	}
}

func newReconciler(t *testing.T, objs ...*tramv1.Line) (*controller.LineReconciler, *fakeCore) {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, tramv1.AddToScheme(scheme))

	builder := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&tramv1.Line{})
	for _, obj := range objs {
		builder = builder.WithObjects(obj)
	}

	core := &fakeCore{lines: map[string]domain.LineSpec{}, resolved: map[string]domain.LineSpec{}}
	return &controller.LineReconciler{Client: builder.Build(), Scheme: scheme, Core: core}, core
}

func request(namespace string) ctrl.Request {
	return ctrl.Request{Namespace: namespace, Name: "s"}
}

func TestReconcileUpsertsOnlyOnChange(t *testing.T) {
	t.Parallel()

	r, core := newReconciler(t, newLine("default"))

	for range 3 {
		_, err := r.Reconcile(t.Context(), request("default"))
		require.NoError(t, err)
	}
	assert.Equal(t, 1, core.upserts)

	var line tramv1.Line
	require.NoError(t, r.Get(t.Context(), types.NamespacedName{Namespace: "default", Name: "s"}, &line))
	assert.True(t, line.Status.Mounted)

	line.Spec.Source.Spec = &runtime.RawExtension{Raw: []byte(`{"http_port":4319}`)}
	require.NoError(t, r.Update(t.Context(), &line))
	_, err := r.Reconcile(t.Context(), request("default"))
	require.NoError(t, err)
	assert.Equal(t, 2, core.upserts)
}

func TestReconcileKeepsNamespacesApart(t *testing.T) {
	t.Parallel()

	r, core := newReconciler(t, newLine("a"), newLine("b"))

	for _, ns := range []string{"a", "b"} {
		_, err := r.Reconcile(t.Context(), request(ns))
		require.NoError(t, err)
	}
	require.Len(t, core.lines, 2)

	var line tramv1.Line
	require.NoError(t, r.Get(t.Context(), types.NamespacedName{Namespace: "a", Name: "s"}, &line))
	require.NoError(t, r.Delete(t.Context(), &line))
	_, err := r.Reconcile(t.Context(), request("a"))
	require.NoError(t, err)

	assert.NotContains(t, core.lines, "a.s")
	assert.Contains(t, core.lines, "b.s")

	_, err = r.Reconcile(t.Context(), request("a"))
	assert.NoError(t, err)
}

func TestToDomainKeepsSpecTypes(t *testing.T) {
	t.Parallel()

	spec, err := controller.ToDomain(defaultLine, *newLine("default"))
	require.NoError(t, err)

	assert.Equal(t, defaultLine, spec.Name)
	assert.Equal(t, map[string]any{"http_port": float64(4318)}, spec.Source.Spec)
	assert.Equal(t, map[string]any{"subject": map[string]any{"register": []any{"a.>"}}}, spec.Sinks[0].Spec)
	assert.Equal(t, domain.MetricsSpec{}, spec.Metrics, "a line without metrics keeps the defaults")
}

func TestToDomainMapsMetrics(t *testing.T) {
	t.Parallel()

	line := newLine("default")
	line.Spec.Metrics = &tramv1.MetricsSpec{
		Records:     &tramv1.NodeMetricsSpec{Stages: new(true)},
		Duration:    &tramv1.NodeMetricsSpec{Source: new(false), Sinks: new(true)},
		RequestSize: new(false),
		Bytes:       &tramv1.NodeMetricsSpec{Source: new(true)},
		Labels:      map[string]string{"router_id": "r1"},
	}

	spec, err := controller.ToDomain(defaultLine, *line)
	require.NoError(t, err)

	assert.Equal(t, domain.MetricsSpec{
		Records:     domain.NodeMetrics{Stages: new(true)},
		Duration:    domain.NodeMetrics{Source: new(false), Sinks: new(true)},
		RequestSize: new(false),
		Bytes:       domain.NodeMetrics{Source: new(true)},
		Labels:      map[string]string{"router_id": "r1"},
	}, spec.Metrics)
}

func TestToDomainMapsComponentMetrics(t *testing.T) {
	t.Parallel()

	line := newLine("default")
	line.Spec.Sinks[0].Metrics = map[string]bool{"operations": true}

	spec, err := controller.ToDomain(defaultLine, *line)
	require.NoError(t, err)
	assert.Equal(t, domain.ComponentMetrics{"operations": true}, spec.Sinks[0].Metrics)
}

func TestReconcileRunsOnlyLinesThatReferToTheDepot(t *testing.T) {
	t.Parallel()

	// The depot label set by hand, without a reference: the cache would hold
	// the Line, but it runs nothing.
	labeled := newLine("default")
	labeled.Labels = map[string]string{tramv1.DepotLabel("mapper"): ""}
	r, core := newReconciler(t, labeled)
	r.Depot = "mapper"

	_, err := r.Reconcile(t.Context(), request("default"))
	require.NoError(t, err)
	assert.Empty(t, core.lines)

	var line tramv1.Line
	key := types.NamespacedName{Namespace: "default", Name: "s"}
	require.NoError(t, r.Get(t.Context(), key, &line))
	assert.False(t, line.Status.Mounted, "the status is left to the depots that run the Line")

	line.Spec.DepotRefs = []tramv1.DepotReference{{Name: "mapper"}}
	require.NoError(t, r.Update(t.Context(), &line))
	_, err = r.Reconcile(t.Context(), request("default"))
	require.NoError(t, err)
	assert.Contains(t, core.lines, defaultLine, "a Line that refers to the depot runs")

	require.NoError(t, r.Get(t.Context(), key, &line))
	line.Spec.DepotRefs = []tramv1.DepotReference{{Name: "routers"}}
	require.NoError(t, r.Update(t.Context(), &line))
	_, err = r.Reconcile(t.Context(), request("default"))
	require.NoError(t, err)
	assert.Empty(t, core.lines, "a Line that no longer refers to the depot stops, even with a stale label")
}
