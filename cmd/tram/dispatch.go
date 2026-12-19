// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
)

type dispatcherOptions struct {
	kubeconfig              string
	watchNamespaces         []string
	leaderElect             bool
	leaderElectionNamespace string
	depotImage              string
	depotLogFormat          string
	depotClusterRole        string
	ui                      uiFlags
}

func newDispatcherCmd(logger *slog.Logger) *cobra.Command {
	var opts dispatcherOptions
	cmd := &cobra.Command{
		Use:   "dispatch",
		Short: "Run the Kubernetes dispatcher of TRAM Depots",
		Long:  "Run the Kubernetes dispatcher of Tram depots",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runDispatcher(cmd.Context(), logger, opts)
		},
	}

	flags := cmd.Flags()
	flags.StringVar(&opts.kubeconfig, "kubeconfig", "", "Kubernetes config file")
	flags.StringSliceVar(&opts.watchNamespaces, "watch-namespace", nil,
		"Namespaces whose Line resources the dispatcher labels, comma-separated (default all)")
	flags.BoolVar(&opts.leaderElect, "leader-elect", true,
		"Let only one of several dispatcher replicas work at a time")
	flags.StringVar(&opts.leaderElectionNamespace, "leader-election-namespace", "",
		"Namespace of the leader election lease (default the pod's namespace; required outside a cluster)")
	flags.StringVar(&opts.depotImage, "depot-image", "",
		"Tram image of the Depots that set no spec.image, usually the dispatcher's own image")
	flags.StringVar(&opts.depotLogFormat, "depot-log-format", textLogFormat,
		"Log format of the Depots that set no spec.runtime.logFormat: text or json")
	flags.StringVar(&opts.depotClusterRole, "depot-cluster-role", k8scrd.DefaultDepotClusterRole,
		"ClusterRole bound to the service account of every Depot in its namespace; "+
			"the dispatcher needs the bind verb on it")
	addUIFlags(flags, &opts.ui)
	return cmd
}

func runDispatcher(ctx context.Context, logger *slog.Logger, opts dispatcherOptions) error {
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	switch opts.depotLogFormat {
	case "", textLogFormat, jsonLogFormat:
	default:
		return fmt.Errorf("invalid --depot-log-format %q: use text or json", opts.depotLogFormat)
	}
	uiOpts, err := opts.ui.options(logger)
	if err != nil {
		return fmt.Errorf("web UI: %w", err)
	}
	m, err := k8scrd.NewDispatcher(k8scrd.DispatcherOptions{
		Kubeconfig:              opts.kubeconfig,
		Namespaces:              opts.watchNamespaces,
		LeaderElection:          opts.leaderElect,
		LeaderElectionNamespace: opts.leaderElectionNamespace,
		DepotImage:              opts.depotImage,
		DepotLogFormat:          opts.depotLogFormat,
		DepotClusterRole:        opts.depotClusterRole,
		UI:                      uiOpts,
	}, logger)
	if err != nil {
		return err
	}
	return m.Run(ctx)
}
