// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

// maxBody bounds the resources the UI accepts; the API server allows 3 MiB.
const maxBody = 3 << 20

func (s *Server) namespaces(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	list, err := c.clientset.CoreV1().Namespaces().List(r.Context(), metav1.ListOptions{})
	if err == nil {
		names := make([]string, 0, len(list.Items))
		for _, ns := range list.Items {
			names = append(names, ns.Name)
		}
		slices.Sort(names)
		writeJSON(w, http.StatusOK, map[string]any{"namespaces": names, "all": true})
		return
	}
	if !apierrors.IsForbidden(err) {
		writeKubeError(w, err)
		return
	}
	// A user who may not list namespaces may still see Engines and Streams in
	// all of them: offer their namespaces. Otherwise offer the manager's;
	// the user can type any other.
	names, all := s.resourceNamespaces(r, c)
	writeJSON(w, http.StatusOK, map[string]any{"namespaces": names, "all": all})
}

// resourceNamespaces returns the namespaces of the Engines and Streams the
// user sees in all namespaces, and whether the user may list both there.
func (s *Server) resourceNamespaces(r *http.Request, c *kubeClients) ([]string, bool) {
	seen := map[string]bool{}
	for _, ns := range s.opts.Namespaces {
		seen[ns] = true
	}
	all := true
	for _, res := range []resource{engines, streams} {
		list, err := c.dynamic.Resource(res.gvr).List(r.Context(), metav1.ListOptions{})
		if err != nil {
			all = false
			continue
		}
		for _, item := range list.Items {
			seen[item.GetNamespace()] = true
		}
	}
	names := make([]string, 0, len(seen))
	for ns := range seen {
		names = append(names, ns)
	}
	slices.Sort(names)
	return names, all
}

// list lists the resources of a namespace, or of all with no namespace.
func (s *Server) list(res resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c := s.clients(w, r)
		if c == nil {
			return
		}
		list, err := c.dynamic.Resource(res.gvr).Namespace(r.URL.Query().Get("namespace")).
			List(r.Context(), metav1.ListOptions{})
		if err != nil {
			writeKubeError(w, err)
			return
		}
		items := make([]map[string]any, 0, len(list.Items))
		for i := range list.Items {
			items = append(items, trimmed(&list.Items[i]))
		}
		writeJSON(w, http.StatusOK, map[string]any{keyItems: items})
	}
}

// trimmed drops the managed fields, which nobody wants to read or edit.
func trimmed(obj *unstructured.Unstructured) map[string]any {
	obj.SetManagedFields(nil)
	return obj.Object
}

// part is a section of a detail view that is loaded on its own: a user may
// see the Engine, but not its pods.
type part[T any] struct {
	Items []T    `json:"items"`
	Error string `json:"error,omitempty"`
}

func partOf[T any](items []T, err error) part[T] {
	if err != nil {
		return part[T]{Items: []T{}, Error: errorMessage(err)}
	}
	if items == nil {
		items = []T{}
	}
	return part[T]{Items: items}
}

func errorMessage(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return status.Status().Message
	}
	return err.Error()
}

type podInfo struct {
	Name     string     `json:"name"`
	Phase    string     `json:"phase"`
	Ready    bool       `json:"ready"`
	Restarts int32      `json:"restarts"`
	Node     string     `json:"node"`
	IP       string     `json:"ip"`
	Started  *time.Time `json:"started,omitempty"`
	Deleting bool       `json:"deleting"`
	Image    string     `json:"image"`
	Reason   string     `json:"reason,omitempty"`
}

type volumeInfo struct {
	Name         string `json:"name"`
	Phase        string `json:"phase"`
	Capacity     string `json:"capacity"`
	StorageClass string `json:"storageClass"`
}

type jobInfo struct {
	Name      string     `json:"name"`
	Active    int32      `json:"active"`
	Succeeded int32      `json:"succeeded"`
	Failed    int32      `json:"failed"`
	Started   *time.Time `json:"started,omitempty"`
	Completed *time.Time `json:"completed,omitempty"`
}

type eventInfo struct {
	Type    string    `json:"type"`
	Reason  string    `json:"reason"`
	Message string    `json:"message"`
	Count   int32     `json:"count"`
	Last    time.Time `json:"last"`
}

func (s *Server) engineDetail(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	ns, name := r.PathValue("ns"), r.PathValue("name")
	engine, err := c.dynamic.Resource(engines.gvr).Namespace(ns).Get(r.Context(), name, metav1.GetOptions{})
	if err != nil {
		writeKubeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"engine":  trimmed(engine),
		"pods":    enginePods(r.Context(), c, ns, name),
		"volumes": engineVolumes(r.Context(), c, ns, name),
		"jobs":    engineJobs(r.Context(), c, ns, name),
		"streams": engineStreams(r.Context(), c, ns, name),
		"events":  s.events(r, c, ns, engines.kind, name),
	})
}

// byEngine selects what the manager generates for an Engine.
func byEngine(name string) metav1.ListOptions {
	return metav1.ListOptions{LabelSelector: labels.Set{tramv1alpha1.EngineLabel: name}.String()}
}

func enginePods(ctx context.Context, c *kubeClients, ns, name string) part[podInfo] {
	list, err := c.clientset.CoreV1().Pods(ns).List(ctx, byEngine(name))
	if err != nil {
		return partOf[podInfo](nil, err)
	}
	pods := make([]podInfo, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, podInfoOf(&list.Items[i]))
	}
	return partOf(pods, nil)
}

func engineVolumes(ctx context.Context, c *kubeClients, ns, name string) part[volumeInfo] {
	list, err := c.clientset.CoreV1().PersistentVolumeClaims(ns).List(ctx, byEngine(name))
	if err != nil {
		return partOf[volumeInfo](nil, err)
	}
	volumes := make([]volumeInfo, 0, len(list.Items))
	for _, pvc := range list.Items {
		v := volumeInfo{Name: pvc.Name, Phase: string(pvc.Status.Phase)}
		if q, ok := pvc.Status.Capacity[corev1.ResourceStorage]; ok {
			v.Capacity = q.String()
		}
		if pvc.Spec.StorageClassName != nil {
			v.StorageClass = *pvc.Spec.StorageClassName
		}
		volumes = append(volumes, v)
	}
	return partOf(volumes, nil)
}

func engineJobs(ctx context.Context, c *kubeClients, ns, name string) part[jobInfo] {
	list, err := c.clientset.BatchV1().Jobs(ns).List(ctx, byEngine(name))
	if err != nil {
		return partOf[jobInfo](nil, err)
	}
	jobs := make([]jobInfo, 0, len(list.Items))
	for _, job := range list.Items {
		info := jobInfo{
			Name: job.Name, Active: job.Status.Active, Succeeded: job.Status.Succeeded, Failed: job.Status.Failed,
		}
		if job.Status.StartTime != nil {
			info.Started = &job.Status.StartTime.Time
		}
		if job.Status.CompletionTime != nil {
			info.Completed = &job.Status.CompletionTime.Time
		}
		jobs = append(jobs, info)
	}
	return partOf(jobs, nil)
}

// engineStreams lists the Streams that name the Engine, by the engine label
// the manager derives from spec.engineRefs.
func engineStreams(ctx context.Context, c *kubeClients, ns, name string) part[map[string]any] {
	list, err := c.dynamic.Resource(streams.gvr).Namespace(ns).List(ctx, metav1.ListOptions{
		LabelSelector: tramv1.EngineLabel(name),
	})
	if err != nil {
		return partOf[map[string]any](nil, err)
	}
	items := make([]map[string]any, 0, len(list.Items))
	for i := range list.Items {
		items = append(items, trimmed(&list.Items[i]))
	}
	return partOf(items, nil)
}

func podInfoOf(pod *corev1.Pod) podInfo {
	info := podInfo{
		Name:     pod.Name,
		Phase:    string(pod.Status.Phase),
		Node:     pod.Spec.NodeName,
		IP:       pod.Status.PodIP,
		Deleting: pod.DeletionTimestamp != nil,
		Reason:   pod.Status.Reason,
	}
	if pod.Status.StartTime != nil {
		info.Started = &pod.Status.StartTime.Time
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			info.Ready = cond.Status == corev1.ConditionTrue
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		info.Restarts += cs.RestartCount
		if info.Image == "" {
			info.Image = cs.Image
		}
		if cs.State.Waiting != nil && info.Reason == "" {
			info.Reason = cs.State.Waiting.Reason
		}
	}
	return info
}

func (s *Server) streamDetail(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	ns, name := r.PathValue("ns"), r.PathValue("name")
	stream, err := c.dynamic.Resource(streams.gvr).Namespace(ns).Get(r.Context(), name, metav1.GetOptions{})
	if err != nil {
		writeKubeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"stream": trimmed(stream),
		"events": s.events(r, c, ns, streams.kind, name),
	})
}

// events lists the newest events about an object.
func (*Server) events(r *http.Request, c *kubeClients, ns, kind, name string) part[eventInfo] {
	list, err := c.clientset.CoreV1().Events(ns).List(r.Context(), metav1.ListOptions{
		FieldSelector: fields.Set{"involvedObject.kind": kind, "involvedObject.name": name}.String(),
	})
	if err != nil {
		return partOf[eventInfo](nil, err)
	}
	events := make([]eventInfo, 0, len(list.Items))
	for _, e := range list.Items {
		last := e.LastTimestamp.Time
		if last.IsZero() {
			last = e.EventTime.Time
		}
		count := e.Count
		if count == 0 {
			count = 1
		}
		events = append(events, eventInfo{Type: e.Type, Reason: e.Reason, Message: e.Message, Count: count, Last: last})
	}
	slices.SortFunc(events, func(a, b eventInfo) int { return b.Last.Compare(a.Last) })
	return partOf(events, nil)
}

// readObject reads the resource of a request body for namespace ns.
func readObject(r *http.Request, res resource, ns string) (*unstructured.Unstructured, error) {
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		return nil, err
	}
	obj := &unstructured.Unstructured{}
	if err = json.Unmarshal(data, &obj.Object); err != nil {
		return nil, fmt.Errorf("the body is no JSON object: %w", err)
	}
	if obj.GetAPIVersion() == "" {
		obj.SetAPIVersion(res.gvr.GroupVersion().String())
	}
	if obj.GetKind() == "" {
		obj.SetKind(res.kind)
	}
	if obj.GetKind() != res.kind || obj.GetAPIVersion() != res.gvr.GroupVersion().String() {
		return nil, fmt.Errorf("expected %s %s, got %s %s",
			res.gvr.GroupVersion(), res.kind, obj.GetAPIVersion(), obj.GetKind())
	}
	if obj.GetNamespace() != "" && obj.GetNamespace() != ns {
		return nil, fmt.Errorf("the resource is in namespace %s, not %s", obj.GetNamespace(), ns)
	}
	obj.SetNamespace(ns)
	// The status belongs to the controllers; the API server ignores it on
	// the main resource anyway.
	delete(obj.Object, "status")
	obj.SetManagedFields(nil)
	return obj, nil
}

func dryRun(r *http.Request) []string {
	if r.URL.Query().Get("dryRun") == "true" {
		return []string{metav1.DryRunAll}
	}
	return nil
}

func (s *Server) create(res resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c := s.clients(w, r)
		if c == nil {
			return
		}
		ns := r.PathValue("ns")
		obj, err := readObject(r, res, ns)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		obj.SetResourceVersion("")
		created, err := c.dynamic.Resource(res.gvr).Namespace(ns).Create(r.Context(), obj, metav1.CreateOptions{
			DryRun: dryRun(r), FieldValidation: metav1.FieldValidationStrict,
		})
		if err != nil {
			writeKubeError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, trimmed(created))
	}
}

// update replaces a resource. The body must carry the resourceVersion it was
// edited from, so a change made meanwhile is a conflict, not overwritten.
func (s *Server) update(res resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c := s.clients(w, r)
		if c == nil {
			return
		}
		ns, name := r.PathValue("ns"), r.PathValue("name")
		obj, err := readObject(r, res, ns)
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if obj.GetName() != name {
			writeError(w, http.StatusBadRequest, fmt.Errorf("the name of a resource cannot change: %s", name))
			return
		}
		if obj.GetResourceVersion() == "" {
			writeError(w, http.StatusBadRequest, errors.New("metadata.resourceVersion is missing"))
			return
		}
		updated, err := c.dynamic.Resource(res.gvr).Namespace(ns).Update(r.Context(), obj, metav1.UpdateOptions{
			DryRun: dryRun(r), FieldValidation: metav1.FieldValidationStrict,
		})
		if err != nil {
			writeKubeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, trimmed(updated))
	}
}

// patch applies a JSON merge patch, for the actions of the UI: suspend a
// stream, scale an Engine, set an annotation.
func (s *Server) patch(res resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c := s.clients(w, r)
		if c == nil {
			return
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
		if err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if !json.Valid(data) || !strings.HasPrefix(strings.TrimSpace(string(data)), "{") {
			writeError(w, http.StatusBadRequest, errors.New("the body is no JSON merge patch"))
			return
		}
		patched, err := c.dynamic.Resource(res.gvr).Namespace(r.PathValue("ns")).Patch(r.Context(),
			r.PathValue("name"), types.MergePatchType, data, metav1.PatchOptions{
				DryRun: dryRun(r), FieldValidation: metav1.FieldValidationStrict,
			})
		if err != nil {
			writeKubeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, trimmed(patched))
	}
}

func (s *Server) remove(res resource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		c := s.clients(w, r)
		if c == nil {
			return
		}
		propagation := metav1.DeletePropagationBackground
		err := c.dynamic.Resource(res.gvr).Namespace(r.PathValue("ns")).Delete(r.Context(), r.PathValue("name"),
			metav1.DeleteOptions{DryRun: dryRun(r), PropagationPolicy: &propagation})
		if err != nil {
			writeKubeError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}
