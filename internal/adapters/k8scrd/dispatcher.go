// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package k8scrd

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/clientcmd"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/depots"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"
)

const (
	// leaderElectionID names the lease the replicas of the dispatcher compete
	// for.
	leaderElectionID = "dispatcher.tram.io"
	// DefaultDepotClusterRole is the role of a Tram instance with the
	// operator enabled, from manifests/tram-dispatcher/rbac/depot/role.yaml.
	DefaultDepotClusterRole = "tram-depot"
)

// DispatcherOptions configure the dispatcher of `tram dispatch`.
type DispatcherOptions struct {
	Kubeconfig string
	// Namespaces limits the dispatcher to the Line resources of these
	// namespaces; all namespaces without any.
	Namespaces []string
	// LeaderElection lets only one of several dispatcher replicas reconcile at a
	// time.
	LeaderElection bool
	// LeaderElectionNamespace holds the lease. In a pod it defaults to the
	// pod's namespace; outside a cluster it is required with LeaderElection.
	LeaderElectionNamespace string
	// DepotImage runs the Depots that set no spec.image.
	DepotImage string
	// DepotLogFormat is the log format of the Depots that set no
	// spec.runtime.logFormat; empty for text.
	DepotLogFormat string
	// DepotClusterRole is bound to the service account of every Depot in
	// its namespace; DefaultDepotClusterRole without it.
	DepotClusterRole string
	// UI serves the web UI on every replica; nil without it.
	UI *UIOptions

	skipNameValidation bool
}

// Dispatcher runs the controllers of `tram dispatch`.
type Dispatcher struct {
	mgr    ctrl.Manager
	logger *slog.Logger
}

func NewDispatcher(opts DispatcherOptions, logger *slog.Logger) (*Dispatcher, error) {
	setLogger(logger)
	cacheOpts := dispatcherCacheOptions()
	for _, ns := range opts.Namespaces {
		// An empty name would stand for all namespaces and silently undo the
		// limit, e.g. after a trailing comma.
		if ns == "" {
			return nil, ErrEmptyNamespace
		}
		if cacheOpts.DefaultNamespaces == nil {
			cacheOpts.DefaultNamespaces = map[string]cache.Config{}
		}
		cacheOpts.DefaultNamespaces[ns] = cache.Config{}
	}

	cfg, err := ctrl.GetConfig()
	if opts.Kubeconfig != "" {
		cfg, err = clientcmd.BuildConfigFromFlags("", opts.Kubeconfig)
	}
	if err != nil {
		return nil, fmt.Errorf("get kube config: %w", err)
	}
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{
		clientgoscheme.AddToScheme, tramv1.AddToScheme, tramv1alpha1.AddToScheme,
	} {
		if err = add(scheme); err != nil {
			return nil, err
		}
	}

	logger.Info("Connecting to Kubernetes", slog.String("host", cfg.Host),
		slog.Any("namespaces", opts.Namespaces), slog.Bool("leader_election", opts.LeaderElection))

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:                  scheme,
		Logger:                  logr.FromSlogHandler(logger.Handler()),
		Cache:                   cacheOpts,
		LeaderElection:          opts.LeaderElection,
		LeaderElectionID:        leaderElectionID,
		LeaderElectionNamespace: opts.LeaderElectionNamespace,
		// The process ends once the dispatcher stops, so the lease can be handed
		// over at once instead of after it expires.
		LeaderElectionReleaseOnCancel: true,
		Controller:                    config.Controller{SkipNameValidation: &opts.skipNameValidation},
		Metrics: server.Options{
			BindAddress: "0",
		},
	})
	if err != nil {
		return nil, err
	}

	if err = (&depots.LineReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("set up line controller: %w", err)
	}
	clusterRole := opts.DepotClusterRole
	if clusterRole == "" {
		clusterRole = DefaultDepotClusterRole
	}
	if err = (&depots.DepotReconciler{
		Client:      mgr.GetClient(),
		Image:       opts.DepotImage,
		LogFormat:   opts.DepotLogFormat,
		ClusterRole: clusterRole,
		Recorder:    mgr.GetEventRecorder(depots.FieldOwner),
	}).SetupWithManager(mgr); err != nil {
		return nil, fmt.Errorf("set up depot controller: %w", err)
	}

	if opts.UI != nil {
		server, uiErr := ui.New(*opts.UI, cfg, scheme, mgr.GetRESTMapper(), logger)
		if uiErr != nil {
			return nil, fmt.Errorf("set up UI: %w", uiErr)
		}
		if err = mgr.Add(server); err != nil {
			return nil, fmt.Errorf("add UI: %w", err)
		}
	}

	return &Dispatcher{mgr: mgr, logger: logger}, nil
}

// dispatcherCacheOptions caches only the resources the dispatcher generates.
func dispatcherCacheOptions() cache.Options {
	generated := cache.ByObject{Label: labels.SelectorFromSet(labels.Set{depots.ManagedByLabel: depots.FieldOwner})}
	return cache.Options{
		ByObject: map[client.Object]cache.ByObject{
			&tramv1.Line{}:                           {Transform: cache.TransformStripManagedFields()},
			&appsv1.Deployment{}:                     generated,
			&corev1.Service{}:                        generated,
			&corev1.ServiceAccount{}:                 generated,
			&rbacv1.RoleBinding{}:                    generated,
			&autoscalingv2.HorizontalPodAutoscaler{}: generated,
			&policyv1.PodDisruptionBudget{}:          generated,
			&appsv1.StatefulSet{}:                    generated,
			&batchv1.Job{}:                           generated,
			&corev1.PersistentVolumeClaim{}:          generated,
			&corev1.Pod{}:                            generated,
		},
	}
}

func (m *Dispatcher) Run(ctx context.Context) error {
	m.logger.InfoContext(ctx, "Starting Kubernetes dispatcher")
	err := m.mgr.Start(ctx)
	m.logger.InfoContext(ctx, "Kubernetes dispatcher stopped", slog.Any("error", err))
	return err
}
