// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	kruntime "k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"
	"github.com/go-tram/tram/internal/adapters/sink"
	"github.com/go-tram/tram/internal/adapters/source"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/core"
	"github.com/go-tram/tram/internal/core/domain"
)

// envCluster is an API server with a UI in front of it.
type envCluster struct {
	admin client.Client
	url   string
	key   []byte
}

func crdPath() string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", "..", "..", "manifests", "crds")
}

func startUI(t *testing.T) *envCluster {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS is not set; run `task test:envtest`")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{crdPath()}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, env.Stop()) })

	scheme := kruntime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, tramv1.AddToScheme(scheme))
	require.NoError(t, tramv1alpha1.AddToScheme(scheme))
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	httpClient, err := rest.HTTPClientFor(cfg)
	require.NoError(t, err)
	mapper, err := apiutil.NewDynamicRESTMapper(cfg, httpClient)
	require.NoError(t, err)

	key := []byte("test key")
	opts := oidcOptions(key)
	logger := slog.New(slog.DiscardHandler)
	stages := stage.NewFactory(logger)
	opts.Checks = ui.Checks{
		Validate: func(spec domain.StreamSpec) error {
			dir := t.TempDir()
			return core.ValidateStream(spec, core.Checks{
				Source: source.NewFactory(logger, source.WithDataDir(dir)).Check,
				Sink:   sink.NewFactory(logger, sink.WithDataDir(dir)).Check,
			}, stages)
		},
		Test: func(ctx context.Context, spec domain.StreamSpec) ([]ui.TestResult, error) {
			results, testErr := core.RunStreamTests(ctx, spec, stages, logger)
			out := make([]ui.TestResult, 0, len(results))
			for _, r := range results {
				out = append(out, ui.TestResult{Name: r.Name, Passed: r.Passed, Problems: r.Problems})
			}
			return out, testErr
		},
	}
	// The admin of envtest may impersonate anyone, as the manager's role
	// allows.
	server, err := ui.New(opts, cfg, scheme, mapper, logger)
	require.NoError(t, err)
	httpServer := httptest.NewServer(server)
	t.Cleanup(httpServer.Close)
	return &envCluster{admin: admin, url: httpServer.URL, key: key}
}

func (c *envCluster) namespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{GenerateName: "ui-test-"}
	require.NoError(t, c.admin.Create(t.Context(), ns))
	return ns.Name
}

// allow lets user edit Streams and Engines in ns.
func (c *envCluster) allow(t *testing.T, ns, user string) {
	t.Helper()
	role := &rbacv1.Role{
		Namespace: ns, Name: "tram-editor",
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{tramv1.GroupVersion.Group},
			Resources: []string{"streams", "engines"},
			Verbs:     []string{"get", "list", "watch", "create", "update", "patch", "delete"},
		}},
	}
	require.NoError(t, c.admin.Create(t.Context(), role))
	binding := &rbacv1.RoleBinding{
		Namespace: ns, Name: "tram-editor-" + user,
		RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: role.Name},
		Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: user}},
	}
	require.NoError(t, c.admin.Create(t.Context(), binding))
}

// call sends a request as user and decodes the JSON answer into out.
func (c *envCluster) call(t *testing.T, user, method, path string, body any, out any) int {
	t.Helper()
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		require.NoError(t, err)
		reader = bytes.NewReader(data)
	}
	req, err := http.NewRequestWithContext(t.Context(), method, c.url+path, reader)
	require.NoError(t, err)
	cookie, err := ui.SessionCookie(c.key, user)
	require.NoError(t, err)
	req.AddCookie(cookie)
	req.Header.Set(ui.CSRFHeader, "1")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	if out != nil && resp.StatusCode != http.StatusNoContent {
		if !assert.NoError(t, json.Unmarshal(data, out), "body: %s", data) {
			return resp.StatusCode
		}
	}
	return resp.StatusCode
}

func streamObject(ns, name, sinkType string) map[string]any {
	return map[string]any{
		"apiVersion": "io.tram.core/v1",
		"kind":       "Stream",
		"metadata":   map[string]any{"name": name, "namespace": ns},
		"spec": map[string]any{
			"engineRefs": []any{map[string]any{"name": "telemetry"}},
			"source":     map[string]any{"name": "in", "type": "otlp", "spec": map[string]any{"http_port": 4318}},
			"sinks":      []any{map[string]any{"name": "out", "type": sinkType, "from": "in"}},
		},
	}
}

func TestUIImpersonatesTheSignedInUser(t *testing.T) {
	t.Parallel()
	c := startUI(t)
	ns := c.namespace(t)
	c.allow(t, ns, "ada")

	var list map[string]any
	assert.Equal(
		t,
		http.StatusForbidden,
		c.call(t, "bob", http.MethodGet, "/api/namespaces/"+ns+"/streams", nil, &list),
		"bob may not list streams, although the manager may",
	)
	assert.Equal(t, http.StatusForbidden,
		c.call(t, "bob", http.MethodPost, "/api/namespaces/"+ns+"/streams", streamObject(ns, "s", "debug"), nil))

	var created tramv1.Stream
	require.Equal(t, http.StatusCreated,
		c.call(t, "ada", http.MethodPost, "/api/namespaces/"+ns+"/streams", streamObject(ns, "s", "debug"), &created))
	assert.Equal(t, "s", created.Name)

	require.Equal(t, http.StatusOK, c.call(t, "ada", http.MethodGet, "/api/namespaces/"+ns+"/streams", nil, &list))
	assert.Len(t, list["items"], 1)

	var other map[string]any
	assert.Equal(t, http.StatusForbidden,
		c.call(t, "ada", http.MethodGet, "/api/namespaces/default/streams", nil, &other), "ada's role is in ns only")
}

func TestUIDetectsConflictingChanges(t *testing.T) {
	t.Parallel()
	c := startUI(t)
	ns := c.namespace(t)
	c.allow(t, ns, "ada")

	var created map[string]any
	require.Equal(t, http.StatusCreated,
		c.call(t, "ada", http.MethodPost, "/api/namespaces/"+ns+"/streams", streamObject(ns, "s", "debug"), &created))

	// Someone else changes the Stream after ada opened it.
	var changed map[string]any
	require.Equal(t, http.StatusOK, c.call(t, "ada", http.MethodPatch, "/api/namespaces/"+ns+"/streams/s",
		map[string]any{"spec": map[string]any{"suspended": true}}, &changed))

	edited := streamObject(ns, "s", "noop")
	edited["metadata"].(map[string]any)["resourceVersion"] = created["metadata"].(map[string]any)["resourceVersion"]
	var errBody map[string]any
	assert.Equal(t, http.StatusConflict,
		c.call(t, "ada", http.MethodPut, "/api/namespaces/"+ns+"/streams/s", edited, &errBody))

	edited["metadata"].(map[string]any)["resourceVersion"] = changed["metadata"].(map[string]any)["resourceVersion"]
	var updated tramv1.Stream
	require.Equal(
		t,
		http.StatusOK,
		c.call(t, "ada", http.MethodPut, "/api/namespaces/"+ns+"/streams/s", edited, &updated),
	)
	assert.Equal(t, "noop", updated.Spec.Sinks[0].Type)

	unknown := streamObject(ns, "s", "noop")
	unknown["metadata"].(map[string]any)["resourceVersion"] = updated.ResourceVersion
	unknown["spec"].(map[string]any)["sinkz"] = []any{}
	assert.Equal(t, http.StatusBadRequest,
		c.call(t, "ada", http.MethodPut, "/api/namespaces/"+ns+"/streams/s", unknown, &errBody),
		"unknown fields are refused, not dropped")
}

func TestUIValidatesAndTestsStreams(t *testing.T) {
	t.Parallel()
	c := startUI(t)
	ns := c.namespace(t)
	c.allow(t, ns, "ada")

	var result struct {
		Valid    bool `json:"valid"`
		Problems []struct {
			Source  string `json:"source"`
			Message string `json:"message"`
		} `json:"problems"`
	}
	require.Equal(t, http.StatusOK, c.call(t, "ada", http.MethodPost, "/api/check/validate",
		map[string]any{"stream": streamObject(ns, "ok", "debug")}, &result))
	assert.True(t, result.Valid, "%+v", result.Problems)

	require.Equal(t, http.StatusOK, c.call(t, "ada", http.MethodPost, "/api/check/validate",
		map[string]any{"stream": streamObject(ns, "bad", "teleporter")}, &result))
	assert.False(t, result.Valid)
	require.NotEmpty(t, result.Problems)
	assert.Equal(t, "tram", result.Problems[0].Source)
	assert.Contains(t, result.Problems[0].Message, "teleporter")

	var list tramv1.StreamList
	require.NoError(t, c.admin.List(t.Context(), &list, client.InNamespace(ns)))
	assert.Empty(t, list.Items, "validating creates nothing")

	require.Equal(t, http.StatusOK, c.call(t, "bob", http.MethodPost, "/api/check/validate",
		map[string]any{"stream": streamObject(ns, "ok", "debug")}, &result))
	assert.False(t, result.Valid, "the dry run runs as bob, who may not create streams")

	logs := map[string]any{"logs": map[string]any{"resourceLogs": []any{map[string]any{"scopeLogs": []any{
		map[string]any{"logRecords": []any{map[string]any{"body": map[string]any{"stringValue": "hi"}}}},
	}}}}}
	var tests struct {
		Results []ui.TestResult `json:"results"`
	}
	require.Equal(t, http.StatusOK, c.call(t, "ada", http.MethodPost, "/api/check/test", map[string]any{
		"stream": streamObject(ns, "ok", "debug"),
		"tests": []any{
			map[string]any{"name": "passes", "input": logs, "expect": map[string]any{"out": logs}},
			map[string]any{"name": "fails", "input": logs, "expect": map[string]any{"out": "drop"}},
		},
	}, &tests))
	require.Len(t, tests.Results, 2)
	assert.True(t, tests.Results[0].Passed, "%+v", tests.Results[0])
	assert.False(t, tests.Results[1].Passed)
}
