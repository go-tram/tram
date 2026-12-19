// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

const (
	// DepotFinalizer keeps a Depot until the volumes of its instances are
	// drained, so deleting it discards no buffered events.
	DepotFinalizer = "tram.io/drain-buffers"

	// drainDeadlineMargin is added to the largest max_age of a Depot's
	// buffers: once a drain Job is older, everything on its volume has
	// expired, and the volume is deleted even if the Job never finished, e.g.
	// because its pod could not start.
	drainDeadlineMargin = time.Hour
	// waitForPod is how long the dispatcher waits before it looks again whether
	// the instance of a volume is gone.
	waitForPod = 10 * time.Second

	// drainJobTTL is how long a finished drain Job is kept with its logs.
	drainJobTTL = time.Hour
	// ClaimUIDAnnotation names the volume claim a drain Job drains, so a Job
	// kept for its logs is not mistaken for the Job of a later claim with the
	// same name.
	ClaimUIDAnnotation = "tram.io/claim-uid"
	// drainNameBytes is how much of the hash names a drain Job: 16 hex
	// characters, enough that two claims of a namespace do not collide.
	drainNameBytes = 8

	defaultDrainCPU    = "50m"
	defaultDrainMemory = "128Mi"
)

// depotState is what exists of a Depot's resources.
type depotState struct {
	deployment  *appsv1.Deployment
	statefulSet *appsv1.StatefulSet
	claims      []corev1.PersistentVolumeClaim
	// deletedClaims are the volume claims being deleted; the finished pod of
	// a drain Job kept for its logs holds its claim until the Job goes.
	deletedClaims []corev1.PersistentVolumeClaim
	// jobs are the drain Jobs by the ordinal of their volume, also finished
	// ones kept for their logs.
	jobs  map[int][]*batchv1.Job
	lines []tramv1.Line
}

// load reads the Depot's resources the dispatcher controls.
func (r *DepotReconciler) load(ctx context.Context, depot *tramv1alpha1.Depot) (*depotState, error) {
	state := &depotState{jobs: map[int][]*batchv1.Job{}}
	key := types.NamespacedName{Namespace: depot.Namespace, Name: ResourceName(depot.Name)}

	var deployment appsv1.Deployment
	switch err := r.Get(ctx, key, &deployment); {
	case err == nil && metav1.IsControlledBy(&deployment, depot):
		state.deployment = &deployment
	case client.IgnoreNotFound(err) != nil:
		return nil, fmt.Errorf("get deployment: %w", err)
	}
	var statefulSet appsv1.StatefulSet
	switch err := r.Get(ctx, key, &statefulSet); {
	case err == nil && metav1.IsControlledBy(&statefulSet, depot):
		state.statefulSet = &statefulSet
	case client.IgnoreNotFound(err) != nil:
		return nil, fmt.Errorf("get stateful set: %w", err)
	}

	var claims corev1.PersistentVolumeClaimList
	if err := r.List(ctx, &claims, client.InNamespace(depot.Namespace),
		client.MatchingLabels{DepotLabel: depot.Name, VolumeLabel: volumeName}); err != nil {
		return nil, fmt.Errorf("list volume claims: %w", err)
	}
	for _, claim := range claims.Items {
		if _, ok := claimOrdinal(depot.Name, claim.Name); !ok {
			continue
		}
		if claim.DeletionTimestamp.IsZero() {
			state.claims = append(state.claims, claim)
		} else {
			state.deletedClaims = append(state.deletedClaims, claim)
		}
	}

	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs, client.InNamespace(depot.Namespace),
		client.MatchingLabels{DrainLabel: depot.Name}); err != nil {
		return nil, fmt.Errorf("list drain jobs: %w", err)
	}
	for i := range jobs.Items {
		job := &jobs.Items[i]
		ordinal, err := strconv.Atoi(job.Labels[OrdinalLabel])
		if err != nil || !metav1.IsControlledBy(job, depot) || !job.DeletionTimestamp.IsZero() {
			continue
		}
		state.jobs[ordinal] = append(state.jobs[ordinal], job)
	}

	var lines tramv1.LineList
	if err := r.List(ctx, &lines, client.InNamespace(depot.Namespace),
		client.HasLabels{tramv1.DepotLabel(depot.Name)}); err != nil {
		return nil, fmt.Errorf("list lines: %w", err)
	}
	state.lines = lines.Items
	return state, nil
}

// workload is a Deployment or StatefulSet of a Depot.
type workload struct {
	kind        string
	deployment  *appsv1.Deployment
	statefulSet *appsv1.StatefulSet
}

// workloads returns the workload the Depot should run on, and the one of
// the other kind it migrates from; nil for what does not exist.
func (s *depotState) workloads(depot *tramv1alpha1.Depot) (*workload, *workload) {
	var deployment, statefulSet *workload
	if s.deployment != nil {
		deployment = &workload{kind: tramv1alpha1.WorkloadDeployment, deployment: s.deployment}
	}
	if s.statefulSet != nil {
		statefulSet = &workload{kind: tramv1alpha1.WorkloadStatefulSet, statefulSet: s.statefulSet}
	}
	if depot.Spec.Storage != nil {
		return statefulSet, deployment
	}
	return deployment, statefulSet
}

func (w *workload) object() client.Object {
	if w.deployment != nil {
		return w.deployment
	}
	return w.statefulSet
}

func (w *workload) replicas() *int32 {
	if w.deployment != nil {
		return w.deployment.Spec.Replicas
	}
	return w.statefulSet.Spec.Replicas
}

func (w *workload) specReplicas() int32 {
	if replicas := w.replicas(); replicas != nil {
		return *replicas
	}
	return 1
}

func (w *workload) statusReplicas() (int32, int32) {
	if w.deployment != nil {
		return w.deployment.Status.Replicas, w.deployment.Status.ReadyReplicas
	}
	return w.statefulSet.Status.Replicas, w.statefulSet.Status.ReadyReplicas
}

// ready reports whether the workload is available: a Deployment by its
// Available condition, a StatefulSet once it runs its current spec with all
// its replicas ready.
func (w *workload) ready() bool {
	if w.deployment != nil {
		for _, c := range w.deployment.Status.Conditions {
			if c.Type == appsv1.DeploymentAvailable {
				return c.Status == corev1.ConditionTrue
			}
		}
		return false
	}
	status := w.statefulSet.Status
	return status.ObservedGeneration >= w.statefulSet.Generation && status.ReadyReplicas >= w.specReplicas()
}

// replicasApply applies the current replicas, to hand them over to the
// autoscaler.
func (w *workload) replicasApply() runtime.ApplyConfiguration {
	replicas := w.specReplicas()
	if w.deployment != nil {
		return appsv1ac.Deployment(w.deployment.Name, w.deployment.Namespace).
			WithSpec(appsv1ac.DeploymentSpec().WithReplicas(replicas))
	}
	return appsv1ac.StatefulSet(w.statefulSet.Name, w.statefulSet.Namespace).
		WithSpec(appsv1ac.StatefulSetSpec().WithReplicas(replicas))
}

// activeBufferWriters returns the names of the Depot's Lines that are not
// suspended and write to a buffer. Reading Lines do not count: drain Jobs
// deliver what the volumes hold through them.
func (s *depotState) activeBufferWriters() []string {
	var names []string
	for i := range s.lines {
		if writesBuffer(&s.lines[i]) {
			names = append(names, s.lines[i].Name)
		}
	}
	return names
}

// storageServes reports whether the Service should select only the instances
// with storage: the Depot has storage, and its StatefulSet is ready or there
// is no Deployment to serve meanwhile. While a migration to storage waits for
// the StatefulSet, both serve.
func (s *depotState) storageServes(depot *tramv1alpha1.Depot) bool {
	if depot.Spec.Storage == nil {
		return false
	}
	if s.deployment == nil {
		return true
	}
	target, _ := s.workloads(depot)
	return target != nil && target.ready()
}

// migrate deletes the workload of the other kind once the one the Depot
// runs on is ready, after spec.storage was added or removed. Until then both
// run: the Service sends traffic to the pods of both, and once a StatefulSet
// is ready, only to its pods, before the Deployment goes. Volumes of a deleted
// StatefulSet stay and are drained.
func (r *DepotReconciler) migrate(ctx context.Context, depot *tramv1alpha1.Depot, state *depotState) error {
	target, other := state.workloads(depot)
	if other == nil || target == nil || !target.ready() {
		return nil
	}
	if err := r.Delete(ctx, other.object()); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %s after migrating: %w", other.kind, err)
	}
	logf.FromContext(ctx).Info("Migrated Depot", "depot", client.ObjectKeyFromObject(depot),
		"from", other.kind, "to", target.kind)
	if other.kind == tramv1alpha1.WorkloadDeployment {
		state.deployment = nil
	} else {
		state.statefulSet = nil
	}
	return nil
}

// drainResult is what drain found.
type drainResult struct {
	// draining counts the volumes without an instance.
	draining int
	failed   int
	// requeue is when to look again; zero if a watch will tell.
	requeue time.Duration
}

func (d *drainResult) requeueAfter(after time.Duration) {
	if after <= 0 {
		after = time.Second
	}
	if d.requeue == 0 || after < d.requeue {
		d.requeue = after
	}
}

// drain makes sure that every volume of the Depot either belongs to a
// running instance or has a drain Job, and deletes volumes whose buffer files
// are drained or expired. A volume belongs to an instance while the
// StatefulSet exists and its ordinal is below the replicas; after scaling
// down, removing storage or deleting the Depot, it does not.
func (r *DepotReconciler) drain(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	state *depotState,
	deleting bool,
) (drainResult, error) {
	pass := drainPass{
		depot:    depot,
		state:    state,
		deleting: deleting,
		discard:  depot.Annotations[tramv1alpha1.DiscardBuffersAnnotation] == labelTrue,
		deadline: maxBufferAge(state.lines) + drainDeadlineMargin,
		log:      logf.FromContext(ctx).WithValues("depot", client.ObjectKeyFromObject(depot)),
	}
	var errs []error
	for i := range state.claims {
		errs = append(errs, r.drainVolume(ctx, &pass, &state.claims[i]))
	}
	if !deleting {
		for i := range state.deletedClaims {
			errs = append(errs, r.releaseClaim(ctx, depot, state, &state.deletedClaims[i]))
		}
	}
	return pass.result, errors.Join(errs...)
}

// releaseClaim deletes the drain Job kept for the logs of a deleted volume
// once an instance needs a volume of the same name again, after storage was
// added back or the Depot scaled up: the Job's finished pod keeps the old
// claim from going, and with it the instance from starting, until the Job's
// time to live ends.
func (r *DepotReconciler) releaseClaim(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	state *depotState,
	claim *corev1.PersistentVolumeClaim,
) error {
	ordinal, _ := claimOrdinal(depot.Name, claim.Name)
	job := state.drainJobFor(ordinal, claim)
	if job == nil || !state.ownsVolume(depot, ordinal) {
		return nil
	}
	logf.FromContext(ctx).Info("Deleting drain Job that holds a deleted volume an instance needs again",
		"depot", client.ObjectKeyFromObject(depot), "claim", claim.Name, "job", job.Name)
	r.event(depot, corev1.EventTypeNormal, "VolumeReleased", "DeleteDrainJob",
		"Deleted drain Job %s early, with its logs: its pod held volume %s, which instance %d needs again",
		job.Name, claim.Name, ordinal)
	return r.deleteJob(ctx, job)
}

// drainPass is one round of drain over a Depot's volumes.
type drainPass struct {
	depot    *tramv1alpha1.Depot
	state    *depotState
	deleting bool
	discard  bool
	deadline time.Duration
	log      logr.Logger
	result   drainResult
}

// volumeStep is what happens to a volume: an instance keeps it, or it is
// handed back to its instance, discarded or drained.
type volumeStep int

const (
	// volumeKeep: an instance runs with the volume.
	volumeKeep volumeStep = iota
	// volumeReturn: scaled up again, the instance continues with its volume,
	// so its unfinished drain Job goes.
	volumeReturn
	// volumeDiscard: the Depot asks to delete it without draining.
	volumeDiscard
	// volumeDrain: no instance runs with it; drainStepFor tells the step.
	volumeDrain
)

// volumeStepFor decides what happens to a volume. owned is whether an
// instance runs with it, discard whether the Depot asks to discard buffers,
// and job its drain Job, nil if it has none.
func volumeStepFor(deleting, owned, discard bool, job *batchv1.Job) volumeStep {
	switch {
	case !deleting && owned && job != nil && !jobFinished(job):
		return volumeReturn
	case !deleting && owned:
		return volumeKeep
	case discard:
		return volumeDiscard
	default:
		return volumeDrain
	}
}

// drainStep is the next step of draining a volume.
type drainStep int

const (
	// drainWaitForInstance: the instance has not stopped, so no Job can
	// mount the volume yet.
	drainWaitForInstance drainStep = iota
	// drainStart: create the drain Job.
	drainStart
	// drainDone: the Job delivered what the volume held; delete it.
	drainDone
	// drainExpired: the Job did not finish before the buffer files expired;
	// delete the volume, nothing on it counts anymore.
	drainExpired
	// drainFailed: the Job failed; wait until the deadline.
	drainFailed
	// drainRunning: wait for the Job.
	drainRunning
)

// drainStepFor decides the next step of draining a volume: instanceGone is
// whether its instance has stopped, job its drain Job, nil if it has none,
// age the Job's age and deadline when the volume's buffer files expire.
func drainStepFor(instanceGone bool, job *batchv1.Job, age, deadline time.Duration) drainStep {
	switch {
	case !instanceGone:
		return drainWaitForInstance
	case job == nil:
		return drainStart
	case jobCondition(job, batchv1.JobComplete):
		return drainDone
	case age >= deadline:
		return drainExpired
	case jobCondition(job, batchv1.JobFailed):
		return drainFailed
	default:
		return drainRunning
	}
}

// drainVolume takes the next step for one volume, as volumeStepFor and
// drainStepFor decide: hand it back to its instance, discard it, start its
// drain Job, or delete it once drained or expired.
func (r *DepotReconciler) drainVolume(
	ctx context.Context,
	pass *drainPass,
	claim *corev1.PersistentVolumeClaim,
) error {
	depot := pass.depot
	ordinal, _ := claimOrdinal(depot.Name, claim.Name)
	job := pass.state.drainJobFor(ordinal, claim)

	switch volumeStepFor(pass.deleting, pass.state.ownsVolume(depot, ordinal), pass.discard, job) {
	case volumeKeep:
		return nil
	case volumeReturn:
		return r.deleteJob(ctx, job)
	case volumeDiscard:
		pass.log.Info("Discarding volume as the Depot asks", "claim", claim.Name)
		r.event(depot, corev1.EventTypeWarning, "VolumeDiscarded", "DeleteVolume",
			"Deleted volume %s without draining it, as the Depot's %s annotation asks",
			claim.Name, tramv1alpha1.DiscardBuffersAnnotation)
		return r.deleteClaim(ctx, claim)
	case volumeDrain:
	}

	pass.result.draining++
	gone, err := r.instanceGone(ctx, depot, ordinal)
	if err != nil {
		pass.result.requeueAfter(waitForPod)
		return err
	}
	var age time.Duration
	if job != nil {
		age = time.Since(job.CreationTimestamp.Time)
	}
	switch drainStepFor(gone, job, age, pass.deadline) {
	case drainWaitForInstance:
		pass.result.requeueAfter(waitForPod)
		return nil
	case drainStart:
		return r.createDrainJob(ctx, depot, ordinal, claim)
	case drainDone:
		pass.log.Info("Volume drained", "claim", claim.Name, "job", job.Name)
		r.event(depot, corev1.EventTypeNormal, "VolumeDrained", "DeleteVolume",
			"Volume %s is drained; its Job %s is kept for %s with its logs", claim.Name, job.Name, drainJobTTL)
		pass.result.draining--
		return r.deleteClaim(ctx, claim)
	case drainExpired:
		pass.log.Info("Deleting volume whose buffer files have expired without being drained",
			"claim", claim.Name, "job", job.Name, "deadline", pass.deadline)
		r.event(depot, corev1.EventTypeWarning, "VolumeExpired", "DeleteVolume",
			"Deleted volume %s: its drain Job %s did not finish within %s, so everything on it has expired",
			claim.Name, job.Name, pass.deadline)
		pass.result.draining--
		return r.deleteClaim(ctx, claim)
	case drainFailed:
		pass.result.failed++
	case drainRunning:
	}
	pass.result.requeueAfter(pass.deadline - age)
	return nil
}

// ownsVolume reports whether an instance runs with the volume of ordinal.
func (s *depotState) ownsVolume(depot *tramv1alpha1.Depot, ordinal int) bool {
	set := s.statefulSet
	if depot.Spec.Storage == nil || set == nil || !set.DeletionTimestamp.IsZero() {
		return false
	}
	replicas := int32(1)
	if set.Spec.Replicas != nil {
		replicas = *set.Spec.Replicas
	}
	return int32(ordinal) < replicas //nolint:gosec // Ordinals of volumes fit.
}

// instanceGone reports whether the instance of a volume has stopped, so a
// drain Job can mount the volume.
func (r *DepotReconciler) instanceGone(ctx context.Context, depot *tramv1alpha1.Depot, ordinal int) (bool, error) {
	key := types.NamespacedName{
		Namespace: depot.Namespace,
		Name:      ResourceName(depot.Name) + "-" + strconv.Itoa(ordinal),
	}
	err := r.Get(ctx, key, &corev1.Pod{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("get instance: %w", err)
	}
	return false, nil
}

func (r *DepotReconciler) createDrainJob(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	ordinal int,
	claim *corev1.PersistentVolumeClaim,
) error {
	job, err := drainJobOf(depot, r.Image, ordinal, claim.UID, r.Scheme())
	if err != nil {
		return err
	}
	err = r.Create(ctx, job)
	if apierrors.IsAlreadyExists(err) {
		// An earlier pass created it and the cache has not seen it yet, or
		// a deleted Job of the claim is still going; its events start the
		// next pass either way.
		logf.FromContext(ctx).Info("Drain Job exists already",
			"depot", client.ObjectKeyFromObject(depot), "claim", claim.Name, "job", job.Name)
		return nil
	}
	if err != nil {
		return fmt.Errorf("create drain job: %w", err)
	}
	logf.FromContext(ctx).Info("Draining volume without an instance",
		"depot", client.ObjectKeyFromObject(depot), "claim", claim.Name, "job", job.Name)
	r.event(depot, corev1.EventTypeNormal, "VolumeDraining", "Drain",
		"Volume %s has no instance; Job %s delivers what its buffers hold", claim.Name, job.Name)
	return nil
}

// drainJobFor returns the drain Job of the claim of ordinal, nil if it has
// none. Jobs of an earlier claim of the same ordinal, kept for their logs,
// do not count.
func (s *depotState) drainJobFor(ordinal int, claim *corev1.PersistentVolumeClaim) *batchv1.Job {
	for _, job := range s.jobs[ordinal] {
		if job.Annotations[ClaimUIDAnnotation] == string(claim.UID) {
			return job
		}
	}
	return nil
}

func jobFinished(job *batchv1.Job) bool {
	return jobCondition(job, batchv1.JobComplete) || jobCondition(job, batchv1.JobFailed)
}

// event records an event on the Depot, if the reconciler has a recorder.
func (r *DepotReconciler) event(
	depot *tramv1alpha1.Depot,
	eventType, reason, action, note string,
	args ...any,
) {
	if r.Recorder != nil {
		r.Recorder.Eventf(depot, nil, eventType, reason, action, note, args...)
	}
}

func (r *DepotReconciler) deleteJob(ctx context.Context, job *batchv1.Job) error {
	err := r.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete drain job: %w", err)
	}
	return nil
}

// deleteClaim deletes a drained, expired or discarded volume. Its drain Job,
// if any, stays for its logs until its time to live ends. Its finished pod
// still holds the claim, so the volume goes with the Job, or earlier once an
// instance needs it again; see releaseClaim.
func (r *DepotReconciler) deleteClaim(ctx context.Context, claim *corev1.PersistentVolumeClaim) error {
	if err := r.Delete(ctx, claim); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete volume claim: %w", err)
	}
	return nil
}

func jobCondition(job *batchv1.Job, condition batchv1.JobConditionType) bool {
	for _, c := range job.Status.Conditions {
		if c.Type == condition && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// ensureFinalizer keeps the Depot on deletion while it has storage or
// volumes, so they are drained first.
func (r *DepotReconciler) ensureFinalizer(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	state *depotState,
) error {
	if depot.Spec.Storage == nil && len(state.claims) == 0 {
		return nil
	}
	if controllerutil.ContainsFinalizer(depot, DepotFinalizer) {
		return nil
	}
	patch := client.MergeFrom(depot.DeepCopy())
	controllerutil.AddFinalizer(depot, DepotFinalizer)
	if err := r.Patch(ctx, depot, patch); err != nil {
		return fmt.Errorf("add finalizer: %w", err)
	}
	return nil
}

// finalize drains the volumes of a Depot being deleted: the instances stop,
// every volume gets a drain Job, and the Depot goes once no volume is left.
func (r *DepotReconciler) finalize(
	ctx context.Context,
	depot *tramv1alpha1.Depot,
	state *depotState,
) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(depot, DepotFinalizer) {
		// The garbage collector deletes the owned resources.
		return ctrl.Result{}, nil
	}
	// The garbage collector deletes owned resources only once the Depot is
	// gone, so the instances are stopped here to free their volumes.
	var instances []client.Object
	if state.deployment != nil && state.deployment.DeletionTimestamp.IsZero() {
		instances = append(instances, state.deployment)
	}
	if state.statefulSet != nil && state.statefulSet.DeletionTimestamp.IsZero() {
		instances = append(instances, state.statefulSet)
	}
	for _, obj := range instances {
		if err := r.Delete(ctx, obj); client.IgnoreNotFound(err) != nil {
			return ctrl.Result{}, fmt.Errorf("stop instances: %w", err)
		}
	}

	drained, err := r.drain(ctx, depot, state, true)
	if err != nil {
		return ctrl.Result{}, err
	}
	if drained.draining > 0 {
		return ctrl.Result{RequeueAfter: drained.requeue}, nil
	}
	patch := client.MergeFrom(depot.DeepCopy())
	controllerutil.RemoveFinalizer(depot, DepotFinalizer)
	if err = r.Patch(ctx, depot, patch); err != nil {
		return ctrl.Result{}, fmt.Errorf("remove finalizer: %w", err)
	}
	logf.FromContext(ctx).Info("Volumes of deleted Depot drained", "depot", client.ObjectKeyFromObject(depot))
	return ctrl.Result{}, nil
}

// claimDepot enqueues the Depot of a volume claim.
func claimDepot(_ context.Context, obj client.Object) []reconcile.Request {
	depot, ok := obj.GetLabels()[DepotLabel]
	if !ok || obj.GetLabels()[VolumeLabel] != volumeName {
		return nil
	}
	return []reconcile.Request{{Namespace: obj.GetNamespace(), Name: depot}}
}

// drainJobOf is the Job that drains the volume of ordinal: `tram drain` with
// the volume as data directory, run as the Depot's service account. Its pod
// carries no DepotLabel, so the Service and the disruption budget leave it
// alone. Its name is drainJobName of the claim.
func drainJobOf(
	depot *tramv1alpha1.Depot, defaultImage string, ordinal int, claim types.UID, scheme *runtime.Scheme,
) (*batchv1.Job, error) {
	image := depot.Spec.Image
	if image == "" {
		image = defaultImage
	}
	if image == "" {
		return nil, fmt.Errorf("%w: no image; set spec.image or the dispatcher's --depot-image", ErrInvalidDepot)
	}
	labels := map[string]string{
		DrainLabel:                    depot.Name,
		OrdinalLabel:                  strconv.Itoa(ordinal),
		ManagedByLabel:                FieldOwner,
		"app.kubernetes.io/name":      "tram",
		"app.kubernetes.io/instance":  depot.Name,
		"app.kubernetes.io/component": "drain",
	}
	logLevel := depot.Spec.Runtime.LogLevel
	if logLevel == "" {
		logLevel = defaultLogLevel
	}

	pod := depot.Spec.PodTemplate.Spec
	security := &corev1.PodSecurityContext{}
	if pod.SecurityContext != nil {
		security = pod.SecurityContext.DeepCopy()
	}
	if security.FSGroup == nil {
		security.FSGroup = new(int64(nonRootGroup))
	}
	resources, err := drainResourcesOf(depot)
	if err != nil {
		return nil, err
	}

	job := &batchv1.Job{
		Name:        drainJobName(depot, ordinal, claim),
		Namespace:   depot.Namespace,
		Labels:      labels,
		Annotations: map[string]string{ClaimUIDAnnotation: string(claim)},
		Spec: batchv1.JobSpec{
			BackoffLimit: new(int32(drainBackoffLimit)),
			// Kept after it finished, so its logs show what it delivered.
			TTLSecondsAfterFinished: new(int32(drainJobTTL / time.Second)),
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					RestartPolicy:      corev1.RestartPolicyOnFailure,
					ServiceAccountName: ResourceName(depot.Name),
					SecurityContext:    security,
					PriorityClassName:  pod.PriorityClassName,
					NodeSelector:       pod.NodeSelector,
					Tolerations:        pod.Tolerations,
					ImagePullSecrets:   pod.ImagePullSecrets,
					Containers: []corev1.Container{{
						Name:            containerName,
						Image:           image,
						ImagePullPolicy: depot.Spec.ImagePullPolicy,
						Args: []string{
							"drain",
							"--log-level=" + logLevel,
							"--depot=" + depot.Name,
							"--watch-namespace=" + depot.Namespace,
							"--data-dir=" + drainMountPath,
						},
						Resources: resources,
						Env:       goMemLimit(resources),
						VolumeMounts: []corev1.VolumeMount{
							{Name: volumeName, MountPath: drainMountPath},
							{Name: tmpVolumeName, MountPath: tmpMountPath},
						},
						SecurityContext: &corev1.SecurityContext{
							RunAsNonRoot:             new(true),
							ReadOnlyRootFilesystem:   new(true),
							AllowPrivilegeEscalation: new(false),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{"ALL"}},
							SeccompProfile: &corev1.SeccompProfile{
								Type: corev1.SeccompProfileTypeRuntimeDefault,
							},
						},
					}},
					Volumes: []corev1.Volume{
						{
							Name: volumeName,
							PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
								ClaimName: ClaimName(depot.Name, ordinal),
							},
						},
						tmpVolume(),
					},
				},
			},
		},
	}
	if err = controllerutil.SetControllerReference(depot, job, scheme); err != nil {
		return nil, err
	}
	return job, nil
}

// tmpVolume is the empty directory for temporary files, which the read-only
// root file system of the containers cannot hold.
func tmpVolume() corev1.Volume {
	return corev1.Volume{Name: tmpVolumeName, EmptyDir: &corev1.EmptyDirVolumeSource{}}
}

// drainJobName names the drain Job of a claim: the same for every pass, so
// two passes that both miss the Job in a stale cache cannot start two Jobs
// for one volume; the second Create fails with AlreadyExists. A hash, since
// the Depot's name alone already fills the length allowed for Job names; a
// claim of the same ordinal created anew has another UID and so another Job.
func drainJobName(depot *tramv1alpha1.Depot, ordinal int, claim types.UID) string {
	sum := sha256.Sum256([]byte(depot.Namespace + "/" + depot.Name + "/" + strconv.Itoa(ordinal) + "/" + string(claim)))
	return "tram-drain-" + hex.EncodeToString(sum[:drainNameBytes])
}

// drainResourcesOf are spec.storage.drainResources, or small requests with
// the instances' limits.
func drainResourcesOf(depot *tramv1alpha1.Depot) (corev1.ResourceRequirements, error) {
	if storage := depot.Spec.Storage; storage != nil && storage.DrainResources != nil {
		return *storage.DrainResources.DeepCopy(), nil
	}
	cpu, err := resource.ParseQuantity(defaultDrainCPU)
	if err != nil {
		return corev1.ResourceRequirements{}, err
	}
	memory, err := resource.ParseQuantity(defaultDrainMemory)
	if err != nil {
		return corev1.ResourceRequirements{}, err
	}
	requests := make(corev1.ResourceList)
	requests[corev1.ResourceCPU] = cpu
	requests[corev1.ResourceMemory] = memory
	return corev1.ResourceRequirements{Requests: requests, Limits: depot.Spec.Resources.Limits.DeepCopy()}, nil
}
