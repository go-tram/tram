// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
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

// handoverFieldOwner co-owns the Deployment's replicas while they are handed
// over to the autoscaler, so the dispatcher can stop applying them without
// resetting them; see replicas.
const handoverFieldOwner = "tram-dispatcher-replicas-handover"

// DepotReconciler runs every Depot as a Deployment of Tram instances started
// with --depot, with a service account bound to ClusterRole in the Depot's
// namespace, a Service and, if the Depot asks for them, a
// HorizontalPodAutoscaler and a PodDisruptionBudget. All of them are applied
// server-side and owned by the Depot, so deleting it deletes them.
type DepotReconciler struct {
	client.Client

	// Image runs the Depots that set no spec.image.
	Image string
	// LogFormat is the log format of the Depots that set no
	// spec.runtime.logFormat; empty for text.
	LogFormat string
	// ClusterRole is bound to the service account of every Depot in its
	// namespace: the role of a Tram instance with the operator enabled.
	ClusterRole string
	// Recorder records events on Depots, e.g. when a volume was drained;
	// nil records none.
	Recorder events.EventRecorder
}

// +kubebuilder:rbac:groups=io.tram.core,resources=depots,verbs=get;list;watch
// +kubebuilder:rbac:groups=io.tram.core,resources=depots/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=io.tram.core,resources=depots/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=clusterroles,verbs=bind,resourceNames=tram-depot
// +kubebuilder:rbac:groups=autoscaling,resources=horizontalpodautoscalers,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=io.tram.core,resources=depots,verbs=update;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *DepotReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var depot tramv1alpha1.Depot
	if err := r.Get(ctx, req.NamespacedName, &depot); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	state, err := r.load(ctx, &depot)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !depot.DeletionTimestamp.IsZero() {
		return r.finalize(ctx, &depot, state)
	}
	if err = r.ensureFinalizer(ctx, &depot, state); err != nil {
		return ctrl.Result{}, err
	}
	before := depot.DeepCopy()

	if writers := state.activeBufferWriters(); depot.Spec.Storage == nil && state.statefulSet != nil &&
		len(writers) > 0 {
		// Removing storage ends the Lines' writes to buffers, so the Depot
		// keeps its StatefulSet until their authors stopped them: suspended
		// or removed the buffer sink. Reading Lines may stay; drain Jobs
		// deliver the volumes through them.
		meta.SetStatusCondition(&depot.Status.Conditions, metav1.Condition{
			Type:   tramv1alpha1.ConditionReconciled,
			Status: metav1.ConditionFalse,
			Reason: "StorageInUse",
			Message: fmt.Sprintf("spec.storage was removed, but Lines still write to buffers on the Depot: %s; "+
				"suspend them or remove their buffer sinks, and the Depot migrates to a Deployment while drain "+
				"Jobs deliver the volumes through the reading Lines", strings.Join(writers, ", ")),
			ObservedGeneration: depot.Generation,
		})
		return ctrl.Result{}, r.patchStatus(ctx, before, &depot)
	}

	applyErr := r.applyAll(ctx, &depot, state)
	reconciled := metav1.Condition{
		Type:               tramv1alpha1.ConditionReconciled,
		Status:             metav1.ConditionTrue,
		Reason:             "Applied",
		Message:            "The resources of the Depot match its spec",
		ObservedGeneration: depot.Generation,
	}
	switch {
	case errors.Is(applyErr, ErrInvalidDepot):
		reconciled.Status, reconciled.Reason, reconciled.Message = metav1.ConditionFalse, "InvalidSpec", applyErr.Error()
		// Retrying cannot fix the spec; a change of it reconciles again.
		applyErr = nil
	case applyErr != nil:
		reconciled.Status, reconciled.Reason, reconciled.Message = metav1.ConditionFalse, "ApplyFailed", applyErr.Error()
	}
	meta.SetStatusCondition(&depot.Status.Conditions, reconciled)

	// The resources just applied, as they are now.
	if state, err = r.load(ctx, &depot); err != nil {
		return ctrl.Result{}, errors.Join(applyErr, err)
	}
	migrateErr := r.migrate(ctx, &depot, state)
	drained, drainErr := r.drain(ctx, &depot, state, false)

	r.observe(&depot, state, drained)
	return ctrl.Result{RequeueAfter: drained.requeue},
		errors.Join(applyErr, migrateErr, drainErr, r.patchStatus(ctx, before, &depot))
}

// applyAll applies the Depot's resources and deletes the autoscaler and the
// disruption budget once the Depot no longer asks for them. The workload is
// a Deployment, or a StatefulSet if the Depot has storage; the other kind is
// left to migrate, which deletes it once the new one is ready.
func (r *DepotReconciler) applyAll(ctx context.Context, depot *tramv1alpha1.Depot, state *depotState) error {
	params := buildParams{
		image: r.Image, logFormat: r.LogFormat, clusterRole: r.ClusterRole, storageOnly: state.storageServes(depot),
	}
	replicas, apply, err := r.replicas(ctx, depot, state)
	if err != nil {
		return err
	}
	if apply {
		params.replicas = &replicas
	}
	res, err := buildResources(depot, params)
	if err != nil {
		return err
	}

	opts := []client.ApplyOption{client.FieldOwner(FieldOwner), client.ForceOwnership}
	applies := []namedApply{
		{"service account", res.serviceAccount},
		{"role binding", res.roleBinding},
		{"service", res.service},
	}
	if res.statefulSet != nil {
		applies = append(applies, namedApply{"stateful set", res.statefulSet})
	} else {
		applies = append(applies, namedApply{"deployment", res.deployment})
	}
	if res.hpa != nil {
		applies = append(applies, namedApply{"horizontal pod autoscaler", res.hpa})
	}
	if res.pdb != nil {
		applies = append(applies, namedApply{"pod disruption budget", res.pdb})
	}
	for _, a := range applies {
		if err = r.Apply(ctx, a.config, opts...); err != nil {
			return fmt.Errorf("apply %s: %w", a.kind, err)
		}
	}

	if res.hpa == nil {
		if err = r.deleteOwned(ctx, depot, &autoscalingv2.HorizontalPodAutoscaler{}); err != nil {
			return err
		}
	}
	if res.pdb == nil {
		if err = r.deleteOwned(ctx, depot, &policyv1.PodDisruptionBudget{}); err != nil {
			return err
		}
	}
	return nil
}

type namedApply struct {
	kind   string
	config runtime.ApplyConfiguration
}

// replicas returns the replicas to apply to the workload, spec.replicas,
// and whether to apply them at all: not while the autoscaler sets them. A new
// autoscaled workload starts with minReplicas, or with the replicas of the
// workload it replaces if they are more, so a migration keeps the capacity.
//
// Dropping the replicas from an apply would reset them to 1 if the dispatcher is
// their only owner, so before it stops applying them, a second field dispatcher
// applies their current value. Once the autoscaler changes them, it owns them,
// and this apply conflicts, which is fine.
func (r *DepotReconciler) replicas(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	state *depotState,
) (int32, bool, error) {
	if !autoscaled(depot) {
		if depot.Spec.Replicas != nil {
			return *depot.Spec.Replicas, true, nil
		}
		return 1, true, nil
	}
	target, other := state.workloads(depot)
	if target == nil {
		replicas := *depot.Spec.Autoscaling.MinReplicas
		if other != nil {
			replicas = max(replicas, other.specReplicas())
		}
		return replicas, true, nil
	}
	if target.replicas() == nil || !ownsReplicas(target.object(), FieldOwner) {
		return 0, false, nil
	}

	handover := target.replicasApply()
	if err := r.Apply(ctx, handover, client.FieldOwner(handoverFieldOwner)); err != nil && !apierrors.IsConflict(err) {
		return 0, false, fmt.Errorf("hand replicas over to the autoscaler: %w", err)
	}
	return 0, false, nil
}

// ownsReplicas tells whether dispatcher applied the workload's replicas.
func ownsReplicas(obj client.Object, dispatcher string) bool {
	for _, entry := range obj.GetManagedFields() {
		if entry.Manager != dispatcher || entry.Operation != metav1.ManagedFieldsOperationApply ||
			entry.FieldsV1 == nil {
			continue
		}
		var fields map[string]map[string]any
		if err := json.Unmarshal(entry.FieldsV1.GetRawBytes(), &fields); err != nil {
			continue
		}
		if _, ok := fields["f:spec"]["f:replicas"]; ok {
			return true
		}
	}
	return false
}

// deleteOwned deletes the Depot's object of obj's kind if the Depot controls
// it.
func (r *DepotReconciler) deleteOwned(ctx context.Context, depot *tramv1alpha1.Depot, obj client.Object) error {
	key := types.NamespacedName{Namespace: depot.Namespace, Name: ResourceName(depot.Name)}
	if err := r.Get(ctx, key, obj); err != nil {
		return client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(obj, depot) {
		return nil
	}
	if err := r.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %s: %w", strings.ToLower(fmt.Sprintf("%T", obj)), err)
	}
	logf.FromContext(ctx).Info("Deleted resource the Depot no longer asks for",
		"depot", client.ObjectKeyFromObject(depot), "resource", fmt.Sprintf("%T", obj))
	return nil
}

// observe fills the status from the workload, the volumes and the Depot's
// Lines.
func (r *DepotReconciler) observe(depot *tramv1alpha1.Depot, state *depotState, drained drainResult) {
	status := &depot.Status
	status.ObservedGeneration = depot.Generation
	status.Selector = DepotLabel + "=" + depot.Name
	status.Lines = int32(len(state.lines)) //nolint:gosec // the number of lines fits.
	status.Workload = workloadKind(depot)
	status.Volumes = int32(len(state.claims))        //nolint:gosec // the number of volumes fits.
	status.DrainingVolumes = int32(drained.draining) //nolint:gosec // the number of volumes fits.
	status.Replicas, status.ReadyReplicas = 0, 0

	ready := metav1.Condition{
		Type:               tramv1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             status.Workload + "Missing",
		Message:            fmt.Sprintf("The %s of the Depot does not exist yet", status.Workload),
		ObservedGeneration: depot.Generation,
	}
	target, other := state.workloads(depot)
	if target != nil {
		status.Replicas, status.ReadyReplicas = target.statusReplicas()
		ready.Reason, ready.Message = status.Workload+"Unavailable", fmt.Sprintf(
			"The %s of the Depot is not ready yet", status.Workload)
		if target.ready() {
			ready.Status, ready.Reason = metav1.ConditionTrue, status.Workload+"Available"
			ready.Message = fmt.Sprintf("The %s of the Depot is ready", status.Workload)
		}
	}
	meta.SetStatusCondition(&status.Conditions, ready)

	migrating := metav1.Condition{
		Type: tramv1alpha1.ConditionMigrating, Status: metav1.ConditionFalse, Reason: "Settled",
		Message: "The instances run as " + status.Workload, ObservedGeneration: depot.Generation,
	}
	if other != nil {
		migrating.Status, migrating.Reason = metav1.ConditionTrue, "To"+status.Workload
		migrating.Message = fmt.Sprintf("The %s keeps running until the %s is ready", other.kind, status.Workload)
	}
	meta.SetStatusCondition(&status.Conditions, migrating)

	draining := metav1.Condition{
		Type: tramv1alpha1.ConditionDraining, Status: metav1.ConditionFalse, Reason: "NothingToDrain",
		Message: "Every volume belongs to an instance", ObservedGeneration: depot.Generation,
	}
	if drained.draining > 0 {
		draining.Status, draining.Reason = metav1.ConditionTrue, "Draining"
		draining.Message = fmt.Sprintf("Drain Jobs deliver what %d volumes without an instance hold", drained.draining)
		if drained.failed > 0 {
			draining.Reason = "DrainFailed"
			draining.Message += fmt.Sprintf(
				"; %d drain Jobs failed: delete them to retry, or wait for the entries to expire",
				drained.failed,
			)
		}
	}
	meta.SetStatusCondition(&status.Conditions, draining)
}

func (r *DepotReconciler) patchStatus(ctx context.Context, before, depot *tramv1alpha1.Depot) error {
	if equality.Semantic.DeepEqual(before.Status, depot.Status) {
		return nil
	}
	if err := r.Status().Patch(ctx, depot, client.MergeFrom(before)); err != nil {
		return fmt.Errorf("patch status: %w", err)
	}
	return nil
}

// MaxConcurrentReconciles bounds how many Depots, or Lines of the
// line-depots controller, the dispatcher reconciles at once, so many changing
// at the same time do not wait for each other; the work queue never
// reconciles one of them twice at once.
const MaxConcurrentReconciles = 8

// SetupWithManager reconciles a Depot when its spec changes, when one of its
// resources changes, e.g. the Deployment's status or a resource deleted by
// hand, and when a Line joins or leaves it.
func (r *DepotReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&tramv1alpha1.Depot{}, builder.WithPredicates(predicate.Or[client.Object](
			predicate.GenerationChangedPredicate{},
			// The discard annotation and the start of a deletion.
			predicate.AnnotationChangedPredicate{},
			deletionStarted(),
		))).
		Owns(&appsv1.Deployment{}).
		Owns(&appsv1.StatefulSet{}).
		Owns(&batchv1.Job{}).
		Watches(&corev1.PersistentVolumeClaim{}, handler.EnqueueRequestsFromMapFunc(claimDepot)).
		Owns(&corev1.Service{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&rbacv1.RoleBinding{}).
		Owns(&autoscalingv2.HorizontalPodAutoscaler{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Watches(&tramv1.Line{}, lineDepots()).
		WithOptions(controller.Options{MaxConcurrentReconciles: MaxConcurrentReconciles}).
		Named("depot").
		Complete(r)
}

// lineDepots enqueues the Depots a Line is labeled for, before and after
// a change of its labels or spec, so their line counts and the storage
// they hold follow.
func lineDepots() handler.EventHandler {
	enqueue := func(q workqueue.TypedRateLimitingInterface[reconcile.Request], objs ...client.Object) {
		for _, obj := range objs {
			for key := range obj.GetLabels() {
				if name, ok := strings.CutPrefix(key, tramv1.DepotLabelPrefix); ok {
					q.Add(reconcile.Request{Namespace: obj.GetNamespace(), Name: name})
				}
			}
		}
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(q, e.Object)
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			// Labels change the Depots a Line belongs to; its spec, e.g.
			// suspending a Line that writes to a buffer, may release the
			// storage a Depot is asked to give up.
			if !equality.Semantic.DeepEqual(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() {
				enqueue(q, e.ObjectOld, e.ObjectNew)
			}
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			enqueue(q, e.Object)
		},
	}
}
