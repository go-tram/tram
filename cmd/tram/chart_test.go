// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"log/slog"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"sigs.k8s.io/yaml"
)

// TestChartArgumentsAreDispatcherFlags renders the Helm chart with several values
// and parses the dispatcher's arguments with the command tree of the binary, so
// the chart never passes a flag `tram dispatch` does not know.
func TestChartArgumentsAreDispatcherFlags(t *testing.T) {
	t.Parallel()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}

	variants := map[string][]string{
		"defaults":           nil,
		"watched namespaces": {"--set", "dispatcher.watchNamespaces={telemetry,edge}"},
		"everything set": {
			"--set", "dispatcher.depotImage=registry.example.com/tram:1.2.3",
			"--set", "dispatcher.leaderElect=false",
			"--set", "dispatcher.logLevel=debug",
			"--set", "dispatcher.extraArgs={--depot-cluster-role=custom}",
		},
	}
	for name, values := range variants {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			args := renderedDispatcherArgs(t, helm, values)
			root := newRootCmd(slog.New(slog.DiscardHandler), &slog.LevelVar{})
			cmd, flags, findErr := root.Find(args)
			require.NoError(t, findErr)
			require.Equal(t, "dispatch", cmd.Name(), "arguments %v", args)
			// Parsing on the subcommand includes the flags it inherits.
			require.NoError(t, cmd.ParseFlags(flags), "arguments %v", args)
			assert.Empty(t, cmd.Flags().Args(), "no stray arguments")
		})
	}
}

// renderedDispatcherArgs renders the chart and returns the arguments of the
// dispatcher's container.
func renderedDispatcherArgs(t *testing.T, helm string, values []string) []string {
	t.Helper()
	chart := filepath.Join("..", "..", "charts", "tram")
	out, err := exec.CommandContext(t.Context(), helm,
		append([]string{"template", "tram", chart, "--namespace", "tram-system"}, values...)...).Output()
	require.NoError(t, err)

	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var obj struct {
			Kind string `json:"kind"`
			Spec struct {
				Template struct {
					Spec struct {
						Containers []struct {
							Name string   `json:"name"`
							Args []string `json:"args"`
						} `json:"containers"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &obj))
		if obj.Kind != "Deployment" {
			continue
		}
		for _, c := range obj.Spec.Template.Spec.Containers {
			if c.Name == "dispatcher" {
				return c.Args
			}
		}
	}
	t.Fatal("the chart renders no dispatcher container")
	return nil
}

// TestChartRunsAsNumericNonRootUser renders the chart and checks that the
// dispatcher's pod names its user by number: the image's user is named, and the
// kubelet refuses to start a pod with runAsNonRoot unless it can verify a
// numeric user. envtest has no kubelet, so the API server accepts it anyway.
func TestChartRunsAsNumericNonRootUser(t *testing.T) {
	t.Parallel()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	chart := filepath.Join("..", "..", "charts", "tram")
	out, err := exec.CommandContext(t.Context(), helm,
		"template", "tram", chart, "--namespace", "tram-system").Output()
	require.NoError(t, err)

	for doc := range strings.SplitSeq(string(out), "\n---\n") {
		var obj struct {
			Kind string `json:"kind"`
			Spec struct {
				Template struct {
					Spec struct {
						SecurityContext struct {
							RunAsNonRoot *bool  `json:"runAsNonRoot"`
							RunAsUser    *int64 `json:"runAsUser"`
						} `json:"securityContext"`
					} `json:"spec"`
				} `json:"template"`
			} `json:"spec"`
		}
		require.NoError(t, yaml.Unmarshal([]byte(doc), &obj))
		if obj.Kind != "Deployment" {
			continue
		}
		security := obj.Spec.Template.Spec.SecurityContext
		require.NotNil(t, security.RunAsNonRoot)
		require.True(t, *security.RunAsNonRoot)
		require.NotNil(t, security.RunAsUser, "runAsNonRoot needs a numeric runAsUser")
		assert.NotZero(t, *security.RunAsUser)
		return
	}
	t.Fatal("the chart renders no Deployment")
}

// TestChartSetsDepotImage checks that the dispatcher knows the image of the
// Depots that set no spec.image: without --depot-image, every such Depot
// fails.
func TestChartSetsDepotImage(t *testing.T) {
	t.Parallel()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}

	args := renderedDispatcherArgs(t, helm, []string{"--set", "image.tag=1.2.3"})
	assert.Contains(t, args, "--depot-image=ghcr.io/go-tram/tram:1.2.3", "the dispatcher's own image by default")

	args = renderedDispatcherArgs(t, helm, []string{"--set", "dispatcher.depotImage=registry.example.com/tram:dev"})
	assert.Contains(t, args, "--depot-image=registry.example.com/tram:dev")
}

// TestChartTreatsEmptyWatchNamespacesAsAll checks the list Helm makes of
// `--set 'dispatcher.watchNamespaces={}'`, [""]: it means every namespace, so the
// dispatcher gets no --watch-namespace= and keeps its ClusterRoleBinding.
func TestChartTreatsEmptyWatchNamespacesAsAll(t *testing.T) {
	t.Parallel()
	helm, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm is not installed")
	}
	values := []string{"--set", "dispatcher.watchNamespaces={}"}

	for _, arg := range renderedDispatcherArgs(t, helm, values) {
		assert.NotContains(t, arg, "--watch-namespace")
	}

	chart := filepath.Join("..", "..", "charts", "tram")
	out, err := exec.CommandContext(t.Context(), helm,
		append([]string{"template", "tram", chart, "--namespace", "tram-system"}, values...)...).Output()
	require.NoError(t, err)
	assert.Contains(t, string(out), "kind: ClusterRoleBinding")
	assert.NotContains(t, string(out), "kind: RoleBinding")
}
