// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/controller"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	roleFile     = "role.yaml"
	operatorName = "tram-operator"
)

// manifest returns the path of a file or directory of manifests/ in the
// repository, where controller-gen writes the CRDs and roles.
func manifest(parts ...string) string {
	return filepath.Join(append([]string{"..", "..", "..", "manifests"}, parts...)...)
}

const (
	eventuallyTimeout = 15 * time.Second
	pollInterval      = 50 * time.Millisecond
	settleTime        = time.Second
)

type cluster struct {
	env   *envtest.Environment
	admin client.Client
}

func startCluster(t *testing.T) *cluster {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run `task test:envtest`")
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{manifest("crds")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })

	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, tramv1.AddToScheme(scheme))
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)

	return &cluster{env: env, admin: admin}
}

func (c *cluster) kubeconfig(t *testing.T, user envtest.User) string {
	t.Helper()
	authUser, err := c.env.AddUser(user, nil)
	require.NoError(t, err)
	content, err := authUser.KubeConfig()
	require.NoError(t, err)

	path := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(path, content, 0o600))
	return path
}

func (c *cluster) adminKubeconfig(t *testing.T) string {
	t.Helper()
	return c.kubeconfig(t, envtest.User{Name: "admin", Groups: []string{"system:masters"}})
}

func (c *cluster) newNamespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{GenerateName: "tram-test-"}
	require.NoError(t, c.admin.Create(t.Context(), ns))
	return ns.Name
}

func (c *cluster) createLine(t *testing.T, namespace, name string) {
	t.Helper()
	line := &tramv1.Line{
		Namespace: namespace, Name: name,
		Spec: tramv1.LineSpec{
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

func (c *cluster) setLabels(t *testing.T, namespace, name string, labels map[string]string) {
	t.Helper()
	var line tramv1.Line
	require.NoError(t, c.admin.Get(t.Context(), types.NamespacedName{Namespace: namespace, Name: name}, &line))
	base := line.DeepCopy()
	line.Labels = labels
	require.NoError(t, c.admin.Patch(t.Context(), &line, client.MergeFrom(base)))
}

func (c *cluster) requireActive(t *testing.T, namespace, name string) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		var line tramv1.Line
		key := types.NamespacedName{Namespace: namespace, Name: name}
		assert.NoError(collect, c.admin.Get(t.Context(), key, &line))
		assert.True(collect, line.Status.Mounted)
	}, eventuallyTimeout, pollInterval)
}

type syncCore struct {
	mu       sync.Mutex
	lines    map[string]domain.LineSpec
	resolved map[string]domain.LineSpec
	// buildTime makes every upsert take that long, like lines whose
	// sinks connect to a broker; inFlight and most count how many ran at
	// once. buildGate, when set, blocks every upsert until gateSize of
	// them are in flight at once and then opens, so a test can prove
	// parallelism without depending on how the scheduler overlaps builds.
	buildTime time.Duration
	inFlight  int
	most      int
	buildGate chan struct{}
	gateSize  int
	// watchers receive a change of a line, like those of the real core,
	// which the operator watches to restore lines changed elsewhere.
	watchers []syncWatcher
}

type syncWatcher struct {
	ctx context.Context
	ch  chan domain.LineSpecWatchEvent
}

func newSyncCore() *syncCore {
	return &syncCore{lines: map[string]domain.LineSpec{}, resolved: map[string]domain.LineSpec{}}
}

func (c *syncCore) UpsertLine(ctx context.Context, s domain.LineSpec) (*domain.LineSpec, error) {
	return c.UpsertResolvedLine(ctx, s, s)
}

func (c *syncCore) UpsertResolvedLine(_ context.Context, s, resolved domain.LineSpec) (*domain.LineSpec, error) {
	c.mu.Lock()
	c.inFlight++
	c.most = max(c.most, c.inFlight)
	gate := c.buildGate
	if gate != nil && c.inFlight >= c.gateSize {
		// Opens once: in-flight builds go up and down, so the size is
		// reached more than once; later builds need not wait.
		close(gate)
		c.buildGate = nil
	}
	c.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-time.After(10 * time.Second):
			// The builds ran one by one, so the gate never opened; let
			// them finish and fail on mostAtOnce below instead of hanging.
		}
	}
	time.Sleep(c.buildTime)

	c.mu.Lock()
	c.inFlight--
	old, exists := c.lines[s.Name]
	changed := !exists || !old.Equal(s) || !c.resolved[s.Name].Equal(resolved)
	c.lines[s.Name] = s
	c.resolved[s.Name] = resolved
	c.mu.Unlock()
	// Like the real core, an unchanged line is no change.
	if changed {
		c.notify(domain.LineSpecWatchEventTypeUpsert, s)
	}
	return &s, nil
}

func (c *syncCore) notify(eventType domain.LineSpecWatchEventType, s domain.LineSpec) {
	c.mu.Lock()
	watchers := slices.Clone(c.watchers)
	c.mu.Unlock()
	for _, w := range watchers {
		select {
		case w.ch <- domain.LineSpecWatchEvent{EventType: eventType, LineSpec: s}:
		case <-w.ctx.Done():
		}
	}
}

// resolvedSinkSpec returns the spec the core runs the first sink of a line
// with.
func (c *syncCore) resolvedSinkSpec(name string) map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.resolved[name]
	if !ok || len(s.Sinks) == 0 {
		return nil
	}
	return s.Sinks[0].Spec
}

func (c *syncCore) PlanLine(_ context.Context, s, _ domain.LineSpec) (*domain.LinePlan, error) {
	return &domain.LinePlan{Line: s.Name, Action: domain.LinePlanActionRebuild}, nil
}

func (c *syncCore) DeleteLine(_ context.Context, name string) error {
	c.mu.Lock()
	s, ok := c.lines[name]
	if !ok {
		c.mu.Unlock()
		return domain.ErrLineNotFound
	}
	delete(c.lines, name)
	c.mu.Unlock()
	c.notify(domain.LineSpecWatchEventTypeDelete, s)
	return nil
}

func (c *syncCore) GetLine(_ context.Context, name string) (*domain.LineSpec, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.lines[name]
	if !ok {
		return nil, domain.ErrLineNotFound
	}
	return &s, nil
}

func (c *syncCore) GetLines(context.Context) ([]domain.LineSpec, error) { return nil, nil }

func (c *syncCore) Watch(ctx context.Context, ch chan domain.LineSpecWatchEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.watchers = append(c.watchers, syncWatcher{ctx: ctx, ch: ch})
	return nil
}

// spec returns the spec of the line name, and whether it exists.
func (c *syncCore) spec(name string) (domain.LineSpec, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.lines[name]
	return s, ok
}

func (c *syncCore) names() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	names := make([]string, 0, len(c.lines))
	for name := range c.lines {
		names = append(names, name)
	}
	return names
}

func (c *syncCore) mostAtOnce() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.most
}

// testLogger collects the logs of a dispatcher or operator and prints them if
// the test fails. It writes to a buffer, not to t: controller-runtime keeps
// the logger of the first dispatcher of the process, which logs on after its
// test has ended.
func testLogger(t *testing.T) *slog.Logger {
	t.Helper()
	out := &syncBuffer{}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("logs of the dispatcher:\n%s", out.String())
		}
	})
	return slog.New(slog.NewTextHandler(out, nil))
}

// syncBuffer is a buffer the goroutines of a dispatcher can write to at once.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func runOperator(t *testing.T, core *syncCore, opts k8scrd.Options) {
	t.Helper()
	op, err := k8scrd.New(core, k8scrd.WithoutNameValidation(opts), testLogger(t))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- op.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
}

func requireLines(t *testing.T, core *syncCore, want ...string) {
	t.Helper()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.ElementsMatch(c, want, core.names())
	}, eventuallyTimeout, pollInterval)
	require.Never(t, func() bool {
		return !assert.ElementsMatch(new(assert.CollectT), want, core.names())
	}, settleTime, pollInterval)
}

func TestOperatorRunsOnlySelectedLines(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	watched, other := c.newNamespace(t), c.newNamespace(t)
	selected := map[string]string{tramv1.DepotLabel("validation"): ""}
	c.createDepotLine(t, watched, "selected", selected, "validation")
	c.createDepotLine(t, watched, "unlabeled", nil, "validation")
	c.createDepotLine(t, other, "selected", selected, "validation")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{
		Kubeconfig: c.adminKubeconfig(t),
		Namespaces: []string{watched},
		Depot:      "validation",
	})

	requireLines(t, core, watched+".selected")
	c.requireActive(t, watched, "selected")

	c.setLabels(t, watched, "selected", nil)
	c.setLabels(t, watched, "unlabeled", selected)
	requireLines(t, core, watched+".unlabeled")
	c.requireActive(t, watched, "unlabeled")
}

func TestOperatorNeedsOnlyRoleBindingInWatchedNamespace(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	content, err := os.ReadFile(manifest("tram-dispatcher", "rbac", "depot", roleFile))
	require.NoError(t, err)
	var role rbacv1.ClusterRole
	require.NoError(t, yaml.Unmarshal(content, &role))
	require.NoError(t, c.admin.Create(t.Context(), &role))

	ns := c.newNamespace(t)
	const user = operatorName
	require.NoError(t, c.admin.Create(t.Context(), &rbacv1.RoleBinding{
		Namespace: ns, Name: "tram",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}))
	c.createLine(t, ns, "s")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{
		Kubeconfig: c.kubeconfig(t, envtest.User{Name: user}),
		Namespaces: []string{ns},
	})

	requireLines(t, core, ns+".s")
	c.requireActive(t, ns, "s")
}

// The operator reads secrets with a role bound in the watched namespace only,
// sees secrets without the depot's label, and applies a changed
// secret to the lines that refer to it.
func TestOperatorAppliesSecrets(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	content, err := os.ReadFile(manifest("tram-dispatcher", "rbac", "depot", roleFile))
	require.NoError(t, err)
	var role rbacv1.ClusterRole
	require.NoError(t, yaml.Unmarshal(content, &role))
	require.NoError(t, c.admin.Create(t.Context(), &role))

	ns := c.newNamespace(t)
	const user = operatorName
	require.NoError(t, c.admin.Create(t.Context(), &rbacv1.RoleBinding{
		Namespace: ns, Name: "tram",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}))

	secret := &corev1.Secret{
		Namespace: ns, Name: "otlp-auth",
		Data: map[string][]byte{"token": []byte("old")},
	}
	require.NoError(t, c.admin.Create(t.Context(), secret))
	require.NoError(t, c.admin.Create(t.Context(), &tramv1.Line{
		Namespace: ns, Name: "s", Labels: map[string]string{tramv1.DepotLabel("validation"): ""},
		Spec: tramv1.LineSpec{
			DepotRefs: depotRefs("validation"),
			Source: tramv1.Spec{
				Name: "in",
				Type: "otlp",
				Spec: &runtime.RawExtension{Raw: []byte(`{"http_port":4318}`)},
			},
			Sinks: []tramv1.ReceiverSpec{
				{Name: "out", Type: "otlp", From: "in", Spec: &runtime.RawExtension{Raw: []byte(
					`{"url":"http://o:4318","headers":{"Authorization":` +
						`{"valueFrom":{"secretKeyRef":{"name":"otlp-auth","key":"token"}}}}}`)}},
			},
		},
	}))

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{
		Kubeconfig: c.kubeconfig(t, envtest.User{Name: user}),
		Namespaces: []string{ns},
		Depot:      "validation",
	})

	token := func() any {
		headers, _ := core.resolvedSinkSpec(ns + ".s")["headers"].(map[string]any)
		return headers["Authorization"]
	}
	require.Eventually(t, func() bool { return token() == "old" }, eventuallyTimeout, pollInterval)
	c.requireActive(t, ns, "s")

	secret.Data["token"] = []byte("new")
	require.NoError(t, c.admin.Update(t.Context(), secret))
	require.Eventually(t, func() bool { return token() == "new" }, eventuallyTimeout, pollInterval,
		"a changed secret is applied without a change to the line")
}

// resolvedTable returns the table of the first stage a line runs with.
func (c *syncCore) resolvedTable(name string) map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	s, ok := c.resolved[name]
	if !ok || len(s.Stages) == 0 {
		return nil
	}
	table, _ := s.Stages[0].Spec["table"].(map[string]any)
	return table
}

// The operator merges the config maps a line selects, with a role bound in
// the watched namespace only and without the depot's label on them,
// and applies created, changed, relabeled and conflicting config maps.
func TestOperatorAppliesConfigMaps(t *testing.T) {
	t.Parallel()
	c := startCluster(t)

	content, err := os.ReadFile(manifest("tram-dispatcher", "rbac", "depot", roleFile))
	require.NoError(t, err)
	var role rbacv1.ClusterRole
	require.NoError(t, yaml.Unmarshal(content, &role))
	require.NoError(t, c.admin.Create(t.Context(), &role))

	ns := c.newNamespace(t)
	const user = operatorName
	require.NoError(t, c.admin.Create(t.Context(), &rbacv1.RoleBinding{
		Namespace: ns, Name: "tram",
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}))

	routing := map[string]string{"tram.io/table": "routing"}
	a := &corev1.ConfigMap{Namespace: ns, Name: "routing-a", Labels: routing, Data: map[string]string{"t1": "r1"}}
	require.NoError(t, c.admin.Create(t.Context(), a))
	require.NoError(t, c.admin.Create(t.Context(), &tramv1.Line{
		Namespace: ns, Name: "s", Labels: map[string]string{tramv1.DepotLabel("mapper"): ""},
		Spec: tramv1.LineSpec{
			DepotRefs: depotRefs("mapper"),
			Source: tramv1.Spec{
				Name: "in",
				Type: "otlp",
				Spec: &runtime.RawExtension{Raw: []byte(`{"http_port":4318}`)},
			},
			Stages: []tramv1.ReceiverSpec{
				{Name: "map", Type: "value_map", From: "in", Spec: &runtime.RawExtension{Raw: []byte(
					`{"source_attr":"tenant","target_attr":"router","default":"none","table":` +
						`{"valueFrom":{"configMapSelector":{"matchLabels":{"tram.io/table":"routing"}}}}}`)}},
			},
			Sinks: []tramv1.ReceiverSpec{{Name: "out", Type: "debug", From: "map"}},
		},
	}))

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{
		Kubeconfig: c.kubeconfig(t, envtest.User{Name: user}),
		Namespaces: []string{ns},
		Depot:      "mapper",
	})
	requireTable := func(want map[string]any, msg string) {
		t.Helper()
		require.Eventually(t, func() bool { return assert.ObjectsAreEqual(want, core.resolvedTable(ns+".s")) },
			eventuallyTimeout, pollInterval, msg)
	}
	requireTable(map[string]any{"t1": "r1"}, "the line runs with the selected config map")
	c.requireActive(t, ns, "s")

	b := &corev1.ConfigMap{Namespace: ns, Name: "routing-b", Labels: routing, Data: map[string]string{"t2": "r2"}}
	require.NoError(t, c.admin.Create(t.Context(), b))
	requireTable(map[string]any{"t1": "r1", "t2": "r2"}, "a created config map is merged")

	a.Data["t1"] = "r3"
	require.NoError(t, c.admin.Update(t.Context(), a))
	requireTable(map[string]any{"t1": "r3", "t2": "r2"}, "a changed config map is applied")

	b.Labels = nil
	require.NoError(t, c.admin.Update(t.Context(), b))
	requireTable(map[string]any{"t1": "r3"}, "a config map that no longer matches is left out")

	conflict := &corev1.ConfigMap{
		Namespace: ns,
		Name:      "routing-c",
		Labels:    routing,
		Data:      map[string]string{"t1": "r9"},
	}
	require.NoError(t, c.admin.Create(t.Context(), conflict))
	require.Eventually(t, func() bool {
		var s tramv1.Line
		return c.admin.Get(t.Context(), types.NamespacedName{Namespace: ns, Name: "s"}, &s) == nil && !s.Status.Mounted
	}, eventuallyTimeout, pollInterval, "conflicting config maps deactivate the line")
	assert.Equal(t, map[string]any{"t1": "r3"}, core.resolvedTable(ns+".s"), "the line keeps its last table")

	require.NoError(t, c.admin.Delete(t.Context(), conflict))
	c.requireActive(t, ns, "s")
}

// A Line resource owns its line: a change through the API or the file
// sync, or a deletion there, is undone right away, not only when the resource
// changes or the instance restarts.
func TestOperatorRestoresLinesChangedElsewhere(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	ns := c.newNamespace(t)
	c.createLine(t, ns, "owned")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{Kubeconfig: c.adminKubeconfig(t), Namespaces: []string{ns}})
	name := ns + ".owned"
	requireLines(t, core, name)
	desired, _ := core.spec(name)

	changed := desired
	changed.Sinks = []domain.SinkSpec{{Name: "elsewhere", Type: "debug", From: "in"}}
	_, err := core.UpsertLine(t.Context(), changed)
	require.NoError(t, err)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		s, ok := core.spec(name)
		assert.True(collect, ok)
		assert.True(collect, s.Equal(desired), "the change from another source was not undone")
	}, eventuallyTimeout, pollInterval)

	require.NoError(t, core.DeleteLine(t.Context(), name))
	requireLines(t, core, name)
}

// Lines without a Line resource that the instance runs are left alone,
// even under a name that looks like one: in a namespace the operator does not
// watch, or of a resource that does not exist.
func TestOperatorLeavesLinesWithoutResource(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	watched, other := c.newNamespace(t), c.newNamespace(t)
	c.createLine(t, other, "elsewhere")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{Kubeconfig: c.adminKubeconfig(t), Namespaces: []string{watched}})

	unowned := []string{watched + ".missing", other + ".elsewhere", "no-namespace"}
	for _, name := range unowned {
		_, err := core.UpsertLine(t.Context(), domain.LineSpec{
			Name:   name,
			Source: domain.SourceSpec{Name: "in", Type: "otlp"},
			Sinks:  []domain.SinkSpec{{Name: "out", Type: "debug", From: "in"}},
		})
		require.NoError(t, err)
	}
	requireLines(t, core, unowned...)
}

// With a depot, a Line resource labeled for it by hand but whose
// spec.depotRefs name another depot does not own the line of its name on
// this instance, so a line of that name is left alone.
func TestOperatorWithDepotLeavesLinesOfOtherDepots(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	ns := c.newNamespace(t)
	c.createDepotLine(t, ns, "byhand", map[string]string{tramv1.DepotLabel("validation"): ""}, "other")

	core := newSyncCore()
	runOperator(t, core, k8scrd.Options{
		Kubeconfig: c.adminKubeconfig(t), Namespaces: []string{ns}, Depot: "validation",
	})
	// The resource runs nothing here; a line created under its name stays.
	requireLines(t, core)
	_, err := core.UpsertLine(t.Context(), domain.LineSpec{
		Name:   ns + ".byhand",
		Source: domain.SourceSpec{Name: "in", Type: "otlp"},
		Sinks:  []domain.SinkSpec{{Name: "out", Type: "debug", From: "in"}},
	})
	require.NoError(t, err)
	requireLines(t, core, ns+".byhand")
}

// An instance builds the Lines it runs in parallel, e.g. when it starts,
// so lines whose sinks take long to connect do not wait for each other.
func TestOperatorBuildsLinesInParallel(t *testing.T) {
	t.Parallel()
	c := startCluster(t)
	ns := c.newNamespace(t)
	const lines = 12
	var want []string
	for i := range lines {
		name := fmt.Sprintf("s%d", i)
		c.createLine(t, ns, name)
		want = append(want, ns+"."+name)
	}

	core := newSyncCore()
	core.buildTime = 300 * time.Millisecond
	// The first builds block until 4 are in flight at once (well below
	// controller.MaxConcurrentReconciles), so the assertion does not
	// depend on the scheduler overlapping them.
	core.gateSize = 4
	core.buildGate = make(chan struct{})
	runOperator(t, core, k8scrd.Options{Kubeconfig: c.adminKubeconfig(t), Namespaces: []string{ns}})

	requireLines(t, core, want...)
	assert.Greater(t, core.mostAtOnce(), 1, "Lines were built one by one")
	assert.LessOrEqual(t, core.mostAtOnce(), controller.MaxConcurrentReconciles)
}
