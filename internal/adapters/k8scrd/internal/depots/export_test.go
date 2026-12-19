// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots

import (
	"context"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	autoscalingv2ac "k8s.io/client-go/applyconfigurations/autoscaling/v2"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	policyv1ac "k8s.io/client-go/applyconfigurations/policy/v1"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

// Resources exposes the apply configurations of a Depot's resources.
type Resources struct{ res resources }

func (r Resources) ServiceAccount() *corev1ac.ServiceAccountApplyConfiguration {
	return r.res.serviceAccount
}
func (r Resources) RoleBinding() *rbacv1ac.RoleBindingApplyConfiguration { return r.res.roleBinding }
func (r Resources) Deployment() *appsv1ac.DeploymentApplyConfiguration   { return r.res.deployment }
func (r Resources) Service() *corev1ac.ServiceApplyConfiguration         { return r.res.service }

func (r Resources) HPA() *autoscalingv2ac.HorizontalPodAutoscalerApplyConfiguration {
	return r.res.hpa
}

func (r Resources) PDB() *policyv1ac.PodDisruptionBudgetApplyConfiguration { return r.res.pdb }

func BuildResources(
	depot *tramv1alpha1.Depot,
	image, clusterRole string,
	replicas *int32,
) (Resources, error) {
	res, err := buildResources(depot, buildParams{image: image, clusterRole: clusterRole, replicas: replicas})
	return Resources{res: res}, err
}

func Autoscaled(depot *tramv1alpha1.Depot) bool { return autoscaled(depot) }

func OwnsReplicas(deployment *appsv1.Deployment, dispatcher string) bool {
	return ownsReplicas(deployment, dispatcher)
}

func ClaimOrdinal(depot, claim string) (int, bool) { return claimOrdinal(depot, claim) }

func MaxBufferAge(lines []tramv1.Line) time.Duration { return maxBufferAge(lines) }

func DrainJobOf(
	depot *tramv1alpha1.Depot, image string, ordinal int, claim types.UID, scheme *runtime.Scheme,
) (*batchv1.Job, error) {
	return drainJobOf(depot, image, "", ordinal, claim, scheme)
}

func LogArgs(depot *tramv1alpha1.Depot, defaultFormat string) []string {
	return logArgs(depot, defaultFormat)
}

func CreateDrainJob(
	ctx context.Context,
	r *DepotReconciler,
	depot *tramv1alpha1.Depot,
	ordinal int,
	claim *corev1.PersistentVolumeClaim,
) error {
	return r.createDrainJob(ctx, depot, ordinal, claim)
}

type (
	VolumeStep = volumeStep
	DrainStep  = drainStep
)

const (
	VolumeKeep    = volumeKeep
	VolumeReturn  = volumeReturn
	VolumeDiscard = volumeDiscard
	VolumeDrain   = volumeDrain

	DrainWaitForInstance = drainWaitForInstance
	DrainStart           = drainStart
	DrainDone            = drainDone
	DrainExpired         = drainExpired
	DrainFailed          = drainFailed
	DrainRunning         = drainRunning
)

func VolumeStepFor(deleting, owned, discard bool, job *batchv1.Job) VolumeStep {
	return volumeStepFor(deleting, owned, discard, job)
}

func DrainStepFor(instanceGone bool, job *batchv1.Job, age, deadline time.Duration) DrainStep {
	return drainStepFor(instanceGone, job, age, deadline)
}
