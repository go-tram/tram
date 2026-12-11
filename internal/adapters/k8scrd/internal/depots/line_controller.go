// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package depots holds the controllers of `tram dispatch`: it runs every
// Depot as a Deployment of Tram instances, or as a StatefulSet with a volume
// per instance if the Depot has storage for buffers, drains volumes without
// an instance, and assigns Lines to Depots by labels derived from their
// spec.depotRefs, which the instances select. It runs no lines itself.
package depots

import (
	"context"
	"fmt"
	"maps"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

// LineReconciler keeps the depot.tram.io/<name> labels of every Line
// equal to its spec.depotRefs, and reports in status.depots whether each
// referenced Depot exists. It owns all labels with that prefix: it adds the
// missing ones and removes those no reference names, including labels set by
// hand.
type LineReconciler struct {
	client.Client
}

// +kubebuilder:rbac:groups=io.tram.core,resources=lines,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=io.tram.core,resources=lines/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *LineReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var line tramv1.Line
	if err := r.Get(ctx, req.NamespacedName, &line); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !line.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	if err := r.syncLabels(ctx, &line); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.syncStatus(ctx, &line)
}

func (r *LineReconciler) syncLabels(ctx context.Context, line *tramv1.Line) error {
	labels := tramv1.WithDepotLabels(line.Labels, line.Spec.DepotRefs)
	if maps.Equal(labels, line.Labels) {
		return nil
	}

	// A merge patch of the labels alone: other labels, e.g. set by a user at
	// the same time, are left alone.
	patch := client.MergeFrom(line.DeepCopy())
	line.Labels = labels
	if err := r.Patch(ctx, line, patch); err != nil {
		return fmt.Errorf("patch depot labels: %w", err)
	}

	logf.FromContext(ctx).Info("Updated depot labels of Line",
		"line", client.ObjectKeyFromObject(line), "depots", depotNames(line.Spec.DepotRefs))
	return nil
}

// syncStatus writes an entry per depot reference to status.depots, with an
// Accepted condition that tells whether the Depot exists. Only the dispatcher
// writes status.depots; the instances write status.mounted.
func (r *LineReconciler) syncStatus(ctx context.Context, line *tramv1.Line) error {
	depots := make([]tramv1.LineDepotStatus, 0, len(line.Spec.DepotRefs))
	for _, ref := range line.Spec.DepotRefs {
		entry := tramv1.LineDepotStatus{Name: ref.Name}
		for _, old := range line.Status.Depots {
			if old.Name == ref.Name {
				entry.Conditions = append(entry.Conditions, old.Conditions...)
			}
		}

		accepted, depot, err := r.accepted(ctx, line, ref.Name)
		if err != nil {
			return err
		}
		meta.SetStatusCondition(&entry.Conditions, accepted)
		if usesBuffer(line) {
			meta.SetStatusCondition(&entry.Conditions, storageAvailable(line, depot))
		} else {
			meta.RemoveStatusCondition(&entry.Conditions, tramv1.ConditionStorageAvailable)
		}
		depots = append(depots, entry)
	}

	if equality.Semantic.DeepEqual(depots, line.Status.Depots) ||
		(len(depots) == 0 && len(line.Status.Depots) == 0) {
		return nil
	}
	patch := client.MergeFrom(line.DeepCopy())
	line.Status.Depots = depots
	if err := r.Status().Patch(ctx, line, patch); err != nil {
		return fmt.Errorf("patch depot status: %w", err)
	}
	return nil
}

// accepted returns the Accepted condition of a Line on a Depot, and the
// Depot if it exists.
func (r *LineReconciler) accepted(
	ctx context.Context,
	line *tramv1.Line,
	name string,
) (metav1.Condition, *tramv1alpha1.Depot, error) {
	condition := metav1.Condition{Type: tramv1.ConditionAccepted, ObservedGeneration: line.Generation}

	var depot tramv1alpha1.Depot
	err := r.Get(ctx, types.NamespacedName{Namespace: line.Namespace, Name: name}, &depot)
	switch {
	case apierrors.IsNotFound(err):
		condition.Status = metav1.ConditionFalse
		condition.Reason = "DepotNotFound"
		condition.Message = fmt.Sprintf("Depot %s does not exist in namespace %s", name, line.Namespace)
	case err != nil:
		return metav1.Condition{}, nil, fmt.Errorf("get depot %s: %w", name, err)
	case !depot.DeletionTimestamp.IsZero():
		condition.Status = metav1.ConditionFalse
		condition.Reason = "DepotDeleting"
		condition.Message = fmt.Sprintf("Depot %s is being deleted", name)
	default:
		condition.Status = metav1.ConditionTrue
		condition.Reason = "DepotFound"
		condition.Message = fmt.Sprintf("Depot %s runs the Line", name)
	}
	if condition.Status != metav1.ConditionTrue {
		return condition, nil, nil
	}
	return condition, &depot, nil
}

// storageAvailable tells whether a Depot can run a Line with a buffer
// sink or source: its instances need a data directory, which only a Depot
// with storage gives them, once they run as a StatefulSet. Elsewhere such a
// Line does not run.
func storageAvailable(line *tramv1.Line, depot *tramv1alpha1.Depot) metav1.Condition {
	condition := metav1.Condition{
		Type: tramv1.ConditionStorageAvailable, Status: metav1.ConditionFalse, ObservedGeneration: line.Generation,
	}
	switch {
	case depot == nil:
		condition.Reason, condition.Message = "DepotNotRunning", "The Depot does not run the Line"
	case depot.Spec.Storage == nil:
		condition.Reason = "DepotHasNoStorage"
		condition.Message = fmt.Sprintf(
			"Depot %s has no storage, so the Line's buffer cannot run; set spec.storage on the Depot", depot.Name)
	case depot.Status.Workload != tramv1alpha1.WorkloadStatefulSet ||
		meta.IsStatusConditionTrue(depot.Status.Conditions, tramv1alpha1.ConditionMigrating):
		condition.Reason = "StorageMigrating"
		condition.Message = fmt.Sprintf(
			"Depot %s moves to instances with storage; the Line runs once they are ready",
			depot.Name,
		)
	default:
		condition.Status, condition.Reason = metav1.ConditionTrue, "StorageAvailable"
		condition.Message = fmt.Sprintf("The instances of Depot %s have storage for the Line's buffer", depot.Name)
	}
	return condition
}

// SetupWithManager reconciles a Line when its spec changes, e.g. its
// depotRefs, when its labels change, so depot labels edited by hand are
// restored, and when a Depot it refers to is created or deleted.
func (r *LineReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&tramv1.Line{}, builder.WithPredicates(predicate.Or[client.Object](
			predicate.GenerationChangedPredicate{},
			predicate.LabelChangedPredicate{},
		))).
		Watches(&tramv1alpha1.Depot{}, handler.EnqueueRequestsFromMapFunc(r.linesOf),
			builder.WithPredicates(depotLifecycle())).
		WithOptions(controller.Options{MaxConcurrentReconciles: MaxConcurrentReconciles}).
		Named("line-depots").
		Complete(r)
}

// linesOf returns the Lines that refer to depot, by their depot label.
func (r *LineReconciler) linesOf(ctx context.Context, depot client.Object) []reconcile.Request {
	var lines tramv1.LineList
	if err := r.List(ctx, &lines,
		client.InNamespace(depot.GetNamespace()),
		client.HasLabels{tramv1.DepotLabel(depot.GetName())}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list Lines of Depot", "depot", depot.GetName())
		return nil
	}
	requests := make([]reconcile.Request, len(lines.Items))
	for i, s := range lines.Items {
		requests[i] = reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&s)}
	}
	return requests
}

// depotLifecycle passes the events that change whether a Depot accepts
// Lines: its creation, deletion and the start of its deletion, and those
// that change whether it stores what buffers hold.
func depotLifecycle() predicate.Funcs {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() {
				return true
			}
			oldDepot, okOld := e.ObjectOld.(*tramv1alpha1.Depot)
			newDepot, okNew := e.ObjectNew.(*tramv1alpha1.Depot)
			return okOld && okNew && persistence(oldDepot) != persistence(newDepot)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// persistence sums up what storageAvailable depends on.
func persistence(depot *tramv1alpha1.Depot) string {
	return fmt.Sprintf("%t/%s/%t", depot.Spec.Storage != nil, depot.Status.Workload,
		meta.IsStatusConditionTrue(depot.Status.Conditions, tramv1alpha1.ConditionMigrating))
}

// deletionStarted passes the update that marks an object for deletion.
func deletionStarted() predicate.Funcs {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return false },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetDeletionTimestamp().IsZero() && !e.ObjectNew.GetDeletionTimestamp().IsZero()
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func depotNames(refs []tramv1.DepotReference) []string {
	names := make([]string, len(refs))
	for i, ref := range refs {
		names[i] = ref.Name
	}
	return names
}
