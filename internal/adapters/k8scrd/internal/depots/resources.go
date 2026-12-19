// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package depots

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	appsv1ac "k8s.io/client-go/applyconfigurations/apps/v1"
	autoscalingv2ac "k8s.io/client-go/applyconfigurations/autoscaling/v2"
	corev1ac "k8s.io/client-go/applyconfigurations/core/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	policyv1ac "k8s.io/client-go/applyconfigurations/policy/v1"
	rbacv1ac "k8s.io/client-go/applyconfigurations/rbac/v1"

	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

const (
	// DepotLabel carries the Depot's name on every resource the dispatcher
	// generates for it, and selects the Depot's pods.
	DepotLabel = tramv1alpha1.DepotLabel

	// ManagedByLabel marks the resources the dispatcher generates; the dispatcher
	// caches only those.
	ManagedByLabel = "app.kubernetes.io/managed-by"
	// FieldOwner is the field dispatcher of the dispatcher's server-side applies,
	// and the value of ManagedByLabel.
	FieldOwner = "tram-dispatcher"

	containerName = "tram"

	defaultHTTPPort         = 8080
	defaultGRPCPort         = 50051
	defaultAdminPort        = tramv1alpha1.DefaultAdminPort
	defaultTargetCPUPercent = 80
	defaultLogLevel         = "info"
	// textLogFormat is the default of --log-format, so it is not passed.
	textLogFormat = "text"

	// VolumeLabel marks the volumes of a Depot's instances.
	VolumeLabel = "tram.io/volume"
	// DrainLabel carries the Depot's name on its drain Jobs, which must not
	// carry DepotLabel: the Service and the disruption budget select it.
	DrainLabel = "tram.io/drain"
	// OrdinalLabel carries the ordinal of the volume a drain Job drains.
	OrdinalLabel = "tram.io/ordinal"
	// StorageLabel marks the pods of instances with storage. Once they are
	// ready, the Service of a Depot with storage selects only them, so no
	// request for a Line with a buffer reaches an instance without one.
	StorageLabel = "tram.io/storage"
	// labelTrue is the value of boolean labels and annotations.
	labelTrue = "true"

	// volumeName is the name of the volume claim template; the claims are
	// called <volumeName>-<StatefulSet>-<ordinal>.
	volumeName       = "data"
	defaultMountPath = "/var/lib/tram"
	// The root file system of the containers is read-only; SQLite, the
	// driver of buffers, writes its temporary files to an empty directory
	// mounted at tmpMountPath instead.
	tmpVolumeName  = "tmp"
	tmpMountPath   = "/tmp"
	drainMountPath = "/data"
	// nonRootGroup is the group of the image's nonroot user; volumes are made
	// writable for it.
	nonRootGroup      = 65532
	drainBackoffLimit = 10
)

// ErrInvalidDepot is the reason of a Depot whose spec cannot be run, e.g.
// one with colliding ports.
var ErrInvalidDepot = errors.New("invalid Depot")

// ResourceName names the resources the dispatcher generates for depot.
func ResourceName(depot string) string {
	return "tram-depot-" + depot
}

// resources are the apply configurations of a Depot's resources. HPA and
// PDB are nil when the Depot does not ask for them.
type resources struct {
	serviceAccount *corev1ac.ServiceAccountApplyConfiguration
	roleBinding    *rbacv1ac.RoleBindingApplyConfiguration
	// Exactly one of deployment and statefulSet is set: a StatefulSet if the
	// Depot has storage.
	deployment  *appsv1ac.DeploymentApplyConfiguration
	statefulSet *appsv1ac.StatefulSetApplyConfiguration
	service     *corev1ac.ServiceApplyConfiguration
	hpa         *autoscalingv2ac.HorizontalPodAutoscalerApplyConfiguration
	pdb         *policyv1ac.PodDisruptionBudgetApplyConfiguration
}

// buildParams are the inputs of buildResources besides the Depot.
type buildParams struct {
	// image runs when the Depot sets none.
	image string
	// logFormat is the log format of the Depots that set none.
	logFormat string
	// clusterRole is bound to the Depot's service account in its namespace.
	clusterRole string
	// replicas of the Deployment; nil leaves them to the autoscaler.
	replicas *int32
	// storageOnly narrows the Service to the instances with storage.
	storageOnly bool
}

// buildResources returns the resources that run depot. It fails with
// ErrInvalidDepot when the Depot has no image or its ports collide.
func buildResources(depot *tramv1alpha1.Depot, params buildParams) (resources, error) {
	image := depot.Spec.Image
	if image == "" {
		image = params.image
	}
	if image == "" {
		return resources{}, fmt.Errorf(
			"%w: no image; set spec.image or the dispatcher's --depot-image",
			ErrInvalidDepot,
		)
	}
	ports, err := portsOf(depot)
	if err != nil {
		return resources{}, err
	}

	name, ns := ResourceName(depot.Name), depot.Namespace
	labels := managedLabels(depot.Name)
	owner := ownerOf(depot)

	podSpec, err := podSpecOf(depot, image, name, ports, logArgs(depot, params.logFormat))
	if err != nil {
		return resources{}, err
	}
	podLabels := maps.Clone(depot.Spec.PodTemplate.Metadata.Labels)
	if podLabels == nil {
		podLabels = map[string]string{}
	}
	if depot.Spec.Storage != nil {
		podLabels[StorageLabel] = labelTrue
	}
	maps.Copy(podLabels, labels)

	template := corev1ac.PodTemplateSpec().
		WithLabels(podLabels).
		WithAnnotations(depot.Spec.PodTemplate.Metadata.Annotations).
		WithSpec(podSpec)
	selector := metav1ac.LabelSelector().WithMatchLabels(map[string]string{DepotLabel: depot.Name})

	res := resources{
		serviceAccount: corev1ac.ServiceAccount(name, ns).WithLabels(labels).WithOwnerReferences(owner),
		roleBinding: rbacv1ac.RoleBinding(name, ns).WithLabels(labels).WithOwnerReferences(owner).
			WithRoleRef(rbacv1ac.RoleRef().
				WithAPIGroup(rbacv1.GroupName).WithKind("ClusterRole").WithName(params.clusterRole)).
			WithSubjects(rbacv1ac.Subject().WithKind(rbacv1.ServiceAccountKind).WithName(name).WithNamespace(ns)),
		service: serviceOf(depot, name, labels, owner, ports, params.storageOnly),
		hpa:     hpaOf(depot, name, labels, owner),
		pdb:     pdbOf(depot, name, labels, owner),
	}
	if storage := depot.Spec.Storage; storage != nil {
		spec := appsv1ac.StatefulSetSpec().
			WithSelector(selector).
			WithTemplate(template).
			WithServiceName(name).
			WithPodManagementPolicy(appsv1.ParallelPodManagement).
			WithPersistentVolumeClaimRetentionPolicy(appsv1ac.StatefulSetPersistentVolumeClaimRetentionPolicy().
				WithWhenDeleted(appsv1.RetainPersistentVolumeClaimRetentionPolicyType).
				WithWhenScaled(appsv1.RetainPersistentVolumeClaimRetentionPolicyType)).
			WithVolumeClaimTemplates(claimTemplateOf(depot.Name, storage))
		if params.replicas != nil {
			spec.WithReplicas(*params.replicas)
		}
		res.statefulSet = appsv1ac.StatefulSet(name, ns).WithLabels(labels).WithOwnerReferences(owner).WithSpec(spec)
	} else {
		spec := appsv1ac.DeploymentSpec().WithSelector(selector).WithTemplate(template)
		if params.replicas != nil {
			spec.WithReplicas(*params.replicas)
		}
		res.deployment = appsv1ac.Deployment(name, ns).WithLabels(labels).WithOwnerReferences(owner).WithSpec(spec)
	}
	return res, nil
}

// workloadKind is the kind of workload that runs depot.
func workloadKind(depot *tramv1alpha1.Depot) string {
	if depot.Spec.Storage != nil {
		return tramv1alpha1.WorkloadStatefulSet
	}
	return tramv1alpha1.WorkloadDeployment
}

// claimTemplateOf is the volume of every instance. The claims carry the
// managed labels, so the dispatcher's cache holds them.
func claimTemplateOf(
	depot string,
	storage *tramv1alpha1.StorageSpec,
) *corev1ac.PersistentVolumeClaimApplyConfiguration {
	labels := managedLabels(depot)
	labels[VolumeLabel] = volumeName
	requests := make(corev1.ResourceList)
	requests[corev1.ResourceStorage] = storage.Size
	spec := corev1ac.PersistentVolumeClaimSpec().
		WithAccessModes(corev1.ReadWriteOnce).
		WithResources(corev1ac.VolumeResourceRequirements().WithRequests(requests))
	if storage.StorageClassName != nil {
		spec.WithStorageClassName(*storage.StorageClassName)
	}
	return corev1ac.PersistentVolumeClaim(volumeName, "").WithLabels(labels).WithSpec(spec)
}

// mountPath is where the instances of depot mount their volume.
func mountPath(storage *tramv1alpha1.StorageSpec) string {
	if storage.MountPath != "" {
		return storage.MountPath
	}
	return defaultMountPath
}

// gracePeriod is the termination grace period of the instances in seconds,
// and whether one is set at all.
func gracePeriod(depot *tramv1alpha1.Depot) (int64, bool) {
	if p := depot.Spec.PodTemplate.Spec.TerminationGracePeriodSeconds; p != nil {
		return *p, true
	}
	return 0, false
}

// ClaimName is the name of the volume claim of the instance with ordinal.
func ClaimName(depot string, ordinal int) string {
	return volumeName + "-" + ResourceName(depot) + "-" + strconv.Itoa(ordinal)
}

// claimOrdinal returns the ordinal of a volume claim of depot, and false
// for other claims.
func claimOrdinal(depot, claim string) (int, bool) {
	prefix := volumeName + "-" + ResourceName(depot) + "-"
	rest, ok := strings.CutPrefix(claim, prefix)
	if !ok {
		return 0, false
	}
	ordinal, err := strconv.Atoi(rest)
	if err != nil || ordinal < 0 || strconv.Itoa(ordinal) != rest {
		return 0, false
	}
	return ordinal, true
}

// managedLabels are the labels of every generated resource and pod.
func managedLabels(depot string) map[string]string {
	return map[string]string{
		DepotLabel:                    depot,
		"app.kubernetes.io/name":      "tram",
		"app.kubernetes.io/instance":  depot,
		"app.kubernetes.io/component": "depot",
		ManagedByLabel:                FieldOwner,
	}
}

func ownerOf(depot *tramv1alpha1.Depot) *metav1ac.OwnerReferenceApplyConfiguration {
	return metav1ac.OwnerReference().
		WithAPIVersion(tramv1alpha1.GroupVersion.String()).
		WithKind("Depot").
		WithName(depot.Name).
		WithUID(depot.UID).
		WithController(true).
		WithBlockOwnerDeletion(true)
}

// port is a port of the tram container, exposed by the Service unless
// internal.
type port struct {
	name     string
	number   int32
	internal bool
}

// portsOf returns the ports of the tram container: the APIs, pprof and the
// Depot's ports, the line APIs first. Two ports with the same number fail.
func portsOf(depot *tramv1alpha1.Depot) ([]port, error) {
	api := depot.Spec.Runtime.API
	ports := []port{
		{name: "http", number: orDefault(api.HTTPPort, defaultHTTPPort)},
		{name: "grpc", number: orDefault(api.GRPCPort, defaultGRPCPort)},
		{name: "admin", number: orDefault(api.AdminPort, defaultAdminPort), internal: true},
	}
	if pprof := depot.Spec.Runtime.Pprof; pprof != nil {
		ports = append(ports, port{name: "pprof", number: pprof.Port, internal: true})
	}
	for _, p := range depot.Spec.Ports {
		ports = append(ports, port{name: p.Name, number: p.Port})
	}

	seen := make(map[int32]string, len(ports))
	for _, p := range ports {
		if other, ok := seen[p.number]; ok {
			return nil, fmt.Errorf("%w: ports %s and %s both use %d", ErrInvalidDepot, other, p.name, p.number)
		}
		seen[p.number] = p.name
	}
	return ports, nil
}

func orDefault(value, def int32) int32 {
	if value == 0 {
		return def
	}
	return value
}

// args are the arguments of `tram`, the image's entrypoint. The line APIs
// listen on all interfaces to be reachable through the Service; the admin API
// and pprof only on the pod's localhost, reachable with kubectl port-forward.
func args(depot *tramv1alpha1.Depot, ports []port, logs []string) []string {
	out := append([]string{"server"}, logs...)
	out = append(out,
		"--http-endpoint=0.0.0.0:"+strconv.Itoa(int(ports[0].number)),
		"--grpc-endpoint=0.0.0.0:"+strconv.Itoa(int(ports[1].number)),
		"--admin-endpoint=127.0.0.1:"+strconv.Itoa(int(ports[2].number)),
	)
	if pprof := depot.Spec.Runtime.Pprof; pprof != nil {
		out = append(out, "--pprof-endpoint=127.0.0.1:"+strconv.Itoa(int(pprof.Port)))
	}
	if storage := depot.Spec.Storage; storage != nil {
		out = append(out, "--data-dir="+mountPath(storage))
	}
	return append(out,
		"--enable-k8s-operator",
		"--depot="+depot.Name,
		"--watch-namespace="+depot.Namespace,
	)
}

// logArgs are the log flags of the Depot's processes: its level, and its
// format, or defaultFormat, unless that is text, the default of the flag.
func logArgs(depot *tramv1alpha1.Depot, defaultFormat string) []string {
	level := cmp.Or(depot.Spec.Runtime.LogLevel, defaultLogLevel)
	out := []string{"--log-level=" + level}
	if format := cmp.Or(depot.Spec.Runtime.LogFormat, defaultFormat); format != "" && format != textLogFormat {
		out = append(out, "--log-format="+format)
	}
	return out
}

func podSpecOf(
	depot *tramv1alpha1.Depot,
	image, serviceAccount string,
	ports []port,
	logs []string,
) (*corev1ac.PodSpecApplyConfiguration, error) {
	container, err := containerOf(depot, image, ports, logs)
	if err != nil {
		return nil, err
	}

	pod := depot.Spec.PodTemplate.Spec
	spec := corev1ac.PodSpec().
		WithServiceAccountName(serviceAccount).
		WithContainers(container).
		WithVolumes(corev1ac.Volume().WithName(tmpVolumeName).WithEmptyDir(corev1ac.EmptyDirVolumeSource()))
	if seconds, ok := gracePeriod(depot); ok {
		spec.WithTerminationGracePeriodSeconds(seconds)
	}
	if pod.PriorityClassName != "" {
		spec.WithPriorityClassName(pod.PriorityClassName)
	}
	if len(pod.NodeSelector) > 0 {
		spec.WithNodeSelector(pod.NodeSelector)
	}
	if err = applyPodScheduling(pod, spec); err != nil {
		return nil, err
	}
	if depot.Spec.Storage != nil {
		writableVolumes(spec)
	}
	return spec, nil
}

// writableVolumes makes volumes writable for the image's nonroot user,
// unless the Depot chose an fsGroup itself.
func writableVolumes(spec *corev1ac.PodSpecApplyConfiguration) {
	if spec.SecurityContext == nil {
		spec.SecurityContext = corev1ac.PodSecurityContext()
	}
	if spec.SecurityContext.FSGroup == nil {
		spec.SecurityContext.WithFSGroup(nonRootGroup)
	}
}

// memoryLimitShare is the share of a container's memory limit that the Go
// runtime keeps its memory below, by GOMEMLIMIT. The rest is for memory the
// runtime does not count, e.g. of SQLite and the stacks of threads.
const memoryLimitShare = 0.9

// goMemLimit returns the environment that tells the Go runtime the memory
// limit of the container, so it collects garbage harder before the container
// is killed for running out of memory: GOMEMLIMIT at memoryLimitShare of the
// limit, in bytes. Without a memory limit, it returns nothing.
func goMemLimit(resources corev1.ResourceRequirements) []corev1.EnvVar {
	limit, ok := resources.Limits[corev1.ResourceMemory]
	if !ok || limit.IsZero() {
		return nil
	}
	bytes := int64(float64(limit.Value()) * memoryLimitShare)
	return []corev1.EnvVar{{Name: "GOMEMLIMIT", Value: strconv.FormatInt(bytes, 10)}}
}

func containerOf(
	depot *tramv1alpha1.Depot,
	image string,
	ports []port,
	logs []string,
) (*corev1ac.ContainerApplyConfiguration, error) {
	container := corev1ac.Container().
		WithName(containerName).
		WithImage(image).
		WithArgs(args(depot, ports, logs)...).
		WithReadinessProbe(corev1ac.Probe().
			WithTCPSocket(corev1ac.TCPSocketAction().WithPort(intstr.FromString("http")))).
		WithSecurityContext(corev1ac.SecurityContext().
			WithRunAsNonRoot(true).
			WithReadOnlyRootFilesystem(true).
			WithAllowPrivilegeEscalation(false).
			WithCapabilities(corev1ac.Capabilities().WithDrop("ALL")).
			WithSeccompProfile(corev1ac.SeccompProfile().WithType(corev1.SeccompProfileTypeRuntimeDefault)))
	if depot.Spec.ImagePullPolicy != "" {
		container.WithImagePullPolicy(depot.Spec.ImagePullPolicy)
	}
	for _, p := range ports {
		if p.internal {
			continue
		}
		container.WithPorts(corev1ac.ContainerPort().
			WithName(p.name).WithContainerPort(p.number).WithProtocol(corev1.ProtocolTCP))
	}
	if storage := depot.Spec.Storage; storage != nil {
		container.WithVolumeMounts(corev1ac.VolumeMount().WithName(volumeName).WithMountPath(mountPath(storage)))
	}
	container.WithVolumeMounts(corev1ac.VolumeMount().WithName(tmpVolumeName).WithMountPath(tmpMountPath))
	for _, env := range goMemLimit(depot.Spec.Resources) {
		container.WithEnv(corev1ac.EnvVar().WithName(env.Name).WithValue(env.Value))
	}
	resources, err := convert[corev1ac.ResourceRequirementsApplyConfiguration](depot.Spec.Resources)
	if err != nil {
		return nil, err
	}
	return container.WithResources(resources), nil
}

// applyPodScheduling copies the fields of the pod template that need a
// conversion into apply configurations.
func applyPodScheduling(pod tramv1alpha1.PodSpec, spec *corev1ac.PodSpecApplyConfiguration) error {
	if err := convertInto(pod.Tolerations, &spec.Tolerations); err != nil {
		return err
	}
	if err := convertInto(pod.TopologySpreadConstraints, &spec.TopologySpreadConstraints); err != nil {
		return err
	}
	if err := convertInto(pod.ImagePullSecrets, &spec.ImagePullSecrets); err != nil {
		return err
	}
	var err error
	if pod.Affinity != nil {
		if spec.Affinity, err = convert[corev1ac.AffinityApplyConfiguration](pod.Affinity); err != nil {
			return err
		}
	}
	if pod.SecurityContext != nil {
		if spec.SecurityContext, err = convert[corev1ac.PodSecurityContextApplyConfiguration](
			pod.SecurityContext); err != nil {
			return err
		}
	}
	return nil
}

func serviceOf(
	depot *tramv1alpha1.Depot,
	name string,
	labels map[string]string,
	owner *metav1ac.OwnerReferenceApplyConfiguration,
	ports []port,
	storageOnly bool,
) *corev1ac.ServiceApplyConfiguration {
	serviceType := depot.Spec.Service.Type
	if serviceType == "" {
		serviceType = corev1.ServiceTypeClusterIP
	}
	spec := corev1ac.ServiceSpec().
		WithType(serviceType).
		WithSelector(serviceSelector(depot.Name, storageOnly))
	for _, p := range ports {
		if p.internal {
			continue
		}
		spec.WithPorts(corev1ac.ServicePort().
			WithName(p.name).WithPort(p.number).WithTargetPort(intstr.FromString(p.name)).
			WithProtocol(corev1.ProtocolTCP))
	}
	return corev1ac.Service(name, depot.Namespace).WithLabels(labels).WithOwnerReferences(owner).WithSpec(spec)
}

// serviceSelector selects the Depot's instances, or only those with storage.
func serviceSelector(depot string, storageOnly bool) map[string]string {
	selector := map[string]string{DepotLabel: depot}
	if storageOnly {
		selector[StorageLabel] = labelTrue
	}
	return selector
}

func hpaOf(
	depot *tramv1alpha1.Depot,
	name string,
	labels map[string]string,
	owner *metav1ac.OwnerReferenceApplyConfiguration,
) *autoscalingv2ac.HorizontalPodAutoscalerApplyConfiguration {
	if !autoscaled(depot) {
		return nil
	}
	scaling := depot.Spec.Autoscaling
	target := int32(defaultTargetCPUPercent)
	if scaling.TargetCPUUtilizationPercentage != nil {
		target = *scaling.TargetCPUUtilizationPercentage
	}
	return autoscalingv2ac.HorizontalPodAutoscaler(name, depot.Namespace).
		WithLabels(labels).WithOwnerReferences(owner).
		WithSpec(autoscalingv2ac.HorizontalPodAutoscalerSpec().
			WithScaleTargetRef(autoscalingv2ac.CrossVersionObjectReference().
				WithAPIVersion(appsv1.SchemeGroupVersion.String()).WithKind(workloadKind(depot)).WithName(name)).
			WithMinReplicas(*scaling.MinReplicas).
			WithMaxReplicas(*scaling.MaxReplicas).
			WithMetrics(autoscalingv2ac.MetricSpec().
				WithType(autoscalingv2.ResourceMetricSourceType).
				WithResource(autoscalingv2ac.ResourceMetricSource().
					WithName(corev1.ResourceCPU).
					WithTarget(autoscalingv2ac.MetricTarget().
						WithType(autoscalingv2.UtilizationMetricType).
						WithAverageUtilization(target)))))
}

func pdbOf(
	depot *tramv1alpha1.Depot,
	name string,
	labels map[string]string,
	owner *metav1ac.OwnerReferenceApplyConfiguration,
) *policyv1ac.PodDisruptionBudgetApplyConfiguration {
	budget := depot.Spec.DisruptionBudget
	if budget == nil {
		return nil
	}
	spec := policyv1ac.PodDisruptionBudgetSpec().
		WithSelector(metav1ac.LabelSelector().WithMatchLabels(map[string]string{DepotLabel: depot.Name}))
	if budget.MinAvailable != nil {
		spec.WithMinAvailable(*budget.MinAvailable)
	}
	if budget.MaxUnavailable != nil {
		spec.WithMaxUnavailable(*budget.MaxUnavailable)
	}
	return policyv1ac.PodDisruptionBudget(name, depot.Namespace).
		WithLabels(labels).WithOwnerReferences(owner).WithSpec(spec)
}

// autoscaled tells whether a HorizontalPodAutoscaler sets the replicas of
// depot. The CRD requires the bounds while autoscaling is enabled.
func autoscaled(depot *tramv1alpha1.Depot) bool {
	scaling := depot.Spec.Autoscaling
	return scaling != nil && scaling.Enabled && scaling.MinReplicas != nil && scaling.MaxReplicas != nil
}

// convert turns a typed value from the Depot's spec into its apply
// configuration, which has the same JSON form.
func convert[T any](in any) (*T, error) {
	data, err := json.Marshal(in)
	if err != nil {
		return nil, fmt.Errorf("marshal %T: %w", in, err)
	}
	out := new(T)
	if err = json.Unmarshal(data, out); err != nil {
		return nil, fmt.Errorf("convert %T: %w", in, err)
	}
	return out, nil
}

// convertInto converts a list from the Depot's spec into the list of apply
// configurations out, leaving it nil when in is empty.
func convertInto[In, Out any](in []In, out *[]Out) error {
	if len(in) == 0 {
		return nil
	}
	converted, err := convert[[]Out](in)
	if err != nil {
		return err
	}
	*out = *converted
	return nil
}
