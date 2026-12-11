// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"log/slog"
	"testing"

	"github.com/spf13/pflag"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes/fake"

	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

func TestTargetPrecedence(t *testing.T) {
	cases := []struct {
		name    string
		flags   targetFlags
		env     map[string]string
		want    target
		wantErr string
	}{
		{name: "localhost by default", want: target{address: defaultAdminEndpoint}},
		{
			name: "TRAM_ADMIN_ENDPOINT",
			env:  map[string]string{adminEndpointEnv: "env:1"},
			want: target{address: "env:1"},
		},
		{
			name: "TRAM_KUBE",
			env:  map[string]string{kubeEnv: "true"},
			want: target{kube: &kubeTarget{}},
		},
		{
			name:    "TRAM_KUBE and TRAM_ADMIN_ENDPOINT",
			env:     map[string]string{kubeEnv: "1", adminEndpointEnv: "env:1"},
			wantErr: "not both",
		},
		{name: "TRAM_KUBE no boolean", env: map[string]string{kubeEnv: "yes please"}, wantErr: "no boolean"},
		{
			name:  "--admin-endpoint over the environment",
			flags: targetFlags{adminEndpoint: "flag:1"},
			env:   map[string]string{kubeEnv: "1"},
			want:  target{address: "flag:1"},
		},
		{
			name:  "--kube over TRAM_ADMIN_ENDPOINT",
			flags: targetFlags{kubeOn: true, kube: kubeTarget{AdminPort: 6000}},
			env:   map[string]string{adminEndpointEnv: "env:1"},
			want:  target{kube: &kubeTarget{AdminPort: 6000}},
		},
		{
			name:  "Kubernetes by default as a kubectl plugin",
			flags: targetFlags{plugin: true},
			want:  target{kube: &kubeTarget{}},
		},
		{
			name:  "TRAM_ADMIN_ENDPOINT over the default of the plugin",
			flags: targetFlags{plugin: true},
			env:   map[string]string{adminEndpointEnv: "env:1"},
			want:  target{address: "env:1"},
		},
		{
			name:  "--depot means Kubernetes",
			flags: targetFlags{kube: kubeTarget{Depot: "telemetry"}},
			want:  target{kube: &kubeTarget{Depot: "telemetry"}},
		},
		{
			name:    "--depot and --admin-endpoint",
			flags:   targetFlags{adminEndpoint: "flag:1", kube: kubeTarget{Depot: "telemetry"}},
			wantErr: "not both",
		},
		{
			name:    "--depot and --selector",
			flags:   targetFlags{kube: kubeTarget{Depot: "a", Selector: "b=c"}},
			wantErr: "not both",
		},
		{
			name:    "Kubernetes flags without Kubernetes",
			flags:   targetFlags{kube: kubeTarget{AdminPort: 6000}},
			wantErr: "need a target in Kubernetes",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(adminEndpointEnv, "")
			t.Setenv(kubeEnv, "")
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			got, err := tc.flags.resolve()
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestKubectlFlags(t *testing.T) {
	t.Parallel()

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	config := addKubeconfigFlags(flags)
	require.False(t, config.set())
	require.NoError(t, flags.Parse([]string{"--context", "prod", "-n", "obs", "--kubeconfig", "/dev/null"}))
	assert.True(t, config.set())
	assert.Equal(t, "prod", config.overrides.CurrentContext)
	assert.Equal(t, "obs", config.overrides.Context.Namespace)
	assert.Equal(t, "/dev/null", config.rules.ExplicitPath)

	_, err := (&targetFlags{config: config}).resolve()
	require.ErrorContains(t, err, "need a target in Kubernetes", "-n without Kubernetes")
	got, err := (&targetFlags{config: config, kubeOn: true}).resolve()
	require.NoError(t, err)
	assert.Same(t, config, got.config)
}

func TestPluginHasOnlyTheCommandsOfTheCLI(t *testing.T) {
	t.Parallel()

	assert.True(t, isPlugin("/usr/local/bin/kubectl-tram"))
	assert.False(t, isPlugin("/usr/local/bin/tram"))

	root := newRootCmdFor(slog.New(slog.DiscardHandler), &slog.LevelVar{}, true)
	var names []string
	for _, c := range root.Commands() {
		names = append(names, c.Name())
	}
	assert.Subset(t, names, []string{"tap", "line", "validate", "components", "test"})
	for _, server := range []string{"server", "dispatch", "drain"} {
		assert.NotContains(t, names, server)
	}
	assert.Equal(t, "kubectl tram", root.DisplayName())
	tap, _, err := root.Find([]string{"tap"})
	require.NoError(t, err)
	assert.Nil(t, tap.Flag("kube"), "Kubernetes is the default")
	assert.NotNil(t, tap.Flag("context"))
}

func depotObject(namespace, name string, adminPort int64) *unstructured.Unstructured {
	e := &unstructured.Unstructured{}
	e.SetAPIVersion("io.tram.core/v1alpha1")
	e.SetKind("Depot")
	e.SetNamespace(namespace)
	e.SetName(name)
	if adminPort != 0 {
		_ = unstructured.SetNestedField(e.Object, adminPort, "spec", "runtime", "api", "adminPort")
	}
	return e
}

func lineObject(namespace, name string, depots ...string) *unstructured.Unstructured {
	s := &unstructured.Unstructured{}
	s.SetAPIVersion("io.tram.core/v1")
	s.SetKind("Line")
	s.SetNamespace(namespace)
	s.SetName(name)
	refs := make([]any, 0, len(depots))
	for _, e := range depots {
		refs = append(refs, map[string]any{"name": e})
	}
	_ = unstructured.SetNestedSlice(s.Object, refs, "spec", "depotRefs")
	return s
}

func fakeConnector(namespace string, objects ...runtime.Object) *kubeConnector {
	lists := map[schema.GroupVersionResource]string{
		depotResource(): "DepotList",
		lineResource():  "LineList",
	}
	return &kubeConnector{
		dynamic:    dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), lists, objects...),
		namespace:  namespace,
		depotPorts: map[string]int{},
	}
}

func TestKubeFindsTheDepots(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		objects    []runtime.Object
		depot      string
		line       string
		isResource bool
		want       []string
		wantErr    string
	}{
		{name: "the Depot named", depot: "a", want: []string{"a"}},
		{
			name:       "the Depots of the Line resource",
			objects:    []runtime.Object{lineObject("obs", "logs", "a", "b")},
			line:       "logs",
			isResource: true,
			want:       []string{"a", "b"},
		},
		{
			name:       "a line without Line resource",
			line:       "logs",
			isResource: true,
			wantErr:    "name the pods with --depot or --selector",
		},
		{
			name:    "the only Depot of the namespace",
			objects: []runtime.Object{depotObject("obs", "a", 0), depotObject("other", "b", 0)},
			want:    []string{"a"},
		},
		{
			name:    "several Depots",
			objects: []runtime.Object{depotObject("obs", "b", 0), depotObject("obs", "a", 0)},
			wantErr: "several Depots in namespace obs (a, b): choose one with --depot",
		},
		{name: "no Depot", wantErr: "no Depot in namespace obs"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			k := fakeConnector("obs", tc.objects...)
			got, err := k.depots(t.Context(), tc.depot, tc.line, tc.isResource)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func readyPodOf(name, depot string) *corev1.Pod {
	return &corev1.Pod{
		Name: name, Namespace: "obs", Labels: map[string]string{
			tramv1alpha1.DepotLabel: depot,
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func TestKubeTakesTheAdminPortOfEachDepot(t *testing.T) {
	t.Parallel()

	k := fakeConnector("obs", depotObject("obs", "a", 6000), depotObject("obs", "b", 0))
	require.NoError(t, k.selectDepots(t.Context(), []string{"a", "b"}))
	assert.Equal(t, "tram.io/depot in (a,b)", k.selector.String())

	k.clientset = fake.NewClientset(readyPodOf("b-1", "b"), readyPodOf("a-1", "a"), readyPodOf("c-1", "c"))
	pods, err := k.pods(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []readyPod{{name: "a-1", port: 6000}, {name: "b-1", port: tramv1alpha1.DefaultAdminPort}}, pods)
}

func TestReadyPods(t *testing.T) {
	t.Parallel()

	pod := func(phase corev1.PodPhase, ready corev1.ConditionStatus, deleting bool) *corev1.Pod {
		p := &corev1.Pod{Status: corev1.PodStatus{
			Phase:      phase,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: ready}},
		}}
		if deleting {
			p.DeletionTimestamp = &metav1.Time{}
		}
		return p
	}
	assert.True(t, ready(pod(corev1.PodRunning, corev1.ConditionTrue, false)))
	assert.False(t, ready(pod(corev1.PodRunning, corev1.ConditionFalse, false)), "not ready yet")
	assert.False(t, ready(pod(corev1.PodPending, corev1.ConditionTrue, false)))
	assert.False(t, ready(pod(corev1.PodRunning, corev1.ConditionTrue, true)), "terminating")
}

func TestLineNameInKubernetes(t *testing.T) {
	t.Parallel()

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	config := addKubeconfigFlags(flags)
	require.NoError(t, flags.Parse([]string{"-n", "obs", "--kubeconfig", "/dev/null"}))
	kube := target{kube: &kubeTarget{}, config: config}

	for name, want := range map[string]string{
		"logs":         "obs.logs",
		"default.logs": "default.logs",
	} {
		got, err := kube.lineName(name)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	got, err := target{address: "local:1"}.lineName("logs")
	require.NoError(t, err)
	assert.Equal(t, "logs", got, "a line without Kubernetes keeps its name")
}
