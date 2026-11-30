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
	"strconv"
	"sync"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/podforward"
	v1 "github.com/go-tram/tram/pkg/gen/go/tram/v1"
)

const (
	tapPodPoll  = 2 * time.Second
	tapKeepOpen = 15 * time.Second
)

// sse writes server-sent events; the taps of all pods write through it.
type sse struct {
	mu      sync.Mutex
	w       io.Writer
	flusher http.Flusher
}

func (s *sse) send(event string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err = fmt.Fprintf(s.w, "event: %s\ndata: %s\n\n", event, payload); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

func (s *sse) comment() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := io.WriteString(s.w, ": keep open\n\n"); err != nil {
		return err
	}
	s.flusher.Flush()
	return nil
}

// notice tells the UI how the tap goes, e.g. that a pod went away.
type notice struct {
	Pod     string `json:"pod,omitempty"`
	Message string `json:"message"`
}

// tapTarget is where a tap goes: the pods of the Engines a Stream names.
type tapTarget struct {
	c        *kubeClients
	ns       string
	selector labels.Selector
	ports    map[string]int
}

// tap streams the events passing a running stream as server-sent events, from
// every ready pod of the Engines the Stream names, like tram tap --kube. The
// pods are reached through port forwards as the user, so the user needs
// permission to create pods/portforward.
func (s *Server) tap(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, errors.New("streaming is not supported"))
		return
	}
	ns, name := r.PathValue("ns"), r.PathValue("name")
	target, err := tapTargetOf(r.Context(), c, ns, name)
	if err != nil {
		writeKubeError(w, err)
		return
	}
	query := r.URL.Query()
	var limit float64
	if v := query.Get("rate"); v != "" {
		if limit, err = strconv.ParseFloat(v, 64); err != nil || limit < 0 {
			writeError(w, http.StatusBadRequest, fmt.Errorf("invalid rate %q", v))
			return
		}
	}
	req := &v1.TapStreamRequest{Name: ns + "." + name, Component: query.Get("component"), Rate: limit}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store")
	h.Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	out := &sse{w: w, flusher: flusher}

	t := &tapRun{target: target, req: req, out: out, running: map[string]context.CancelFunc{}}
	if limit > 0 {
		// Every pod sends up to the rate; the UI keeps it for all together.
		t.limiter = rate.NewLimiter(rate.Limit(limit), max(1, int(limit)))
	}
	t.run(r.Context())
}

func tapTargetOf(ctx context.Context, c *kubeClients, ns, name string) (*tapTarget, error) {
	return streamTarget(ctx, c, ns, name, func(e *tramv1alpha1.Engine) int {
		if e.Spec.Runtime.API.AdminPort != 0 {
			return int(e.Spec.Runtime.API.AdminPort)
		}
		return tramv1alpha1.DefaultAdminPort
	})
}

// streamTarget is the pods of the Engines a Stream names, with the port of
// each Engine that port returns; an Engine that cannot be read gets the port
// of an empty Engine.
func streamTarget(
	ctx context.Context, c *kubeClients, ns, name string, port func(*tramv1alpha1.Engine) int,
) (*tapTarget, error) {
	var stream tramv1.Stream
	if err := c.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &stream); err != nil {
		return nil, err
	}
	if len(stream.Spec.EngineRefs) == 0 {
		return nil, fmt.Errorf("the Stream %s names no Engine", name)
	}
	target := &tapTarget{c: c, ns: ns, ports: map[string]int{}}
	names := make([]string, 0, len(stream.Spec.EngineRefs))
	for _, ref := range stream.Spec.EngineRefs {
		var engine tramv1alpha1.Engine
		if err := c.client.Get(ctx, types.NamespacedName{Namespace: ns, Name: ref.Name}, &engine); err != nil {
			engine = tramv1alpha1.Engine{}
		}
		target.ports[ref.Name] = port(&engine)
		names = append(names, ref.Name)
	}
	requirement, err := labels.NewRequirement(tramv1alpha1.EngineLabel, selection.In, names)
	if err != nil {
		return nil, err
	}
	target.selector = labels.NewSelector().Add(*requirement)
	return target, nil
}

// tapRun taps every ready pod until the request ends, following scaling and
// rollouts.
type tapRun struct {
	target  *tapTarget
	req     *v1.TapStreamRequest
	out     *sse
	limiter *rate.Limiter

	mu      sync.Mutex
	dropped uint64
	running map[string]context.CancelFunc
	wg      sync.WaitGroup
}

func (t *tapRun) run(ctx context.Context) {
	defer t.wg.Wait()
	poll := time.NewTicker(tapPodPoll)
	defer poll.Stop()
	keepOpen := time.NewTicker(tapKeepOpen)
	defer keepOpen.Stop()
	waiting := false
	for {
		pods, err := t.pods(ctx)
		if err != nil && ctx.Err() == nil {
			_ = t.out.send("failed", notice{Message: errorMessage(err)})
			return
		}
		t.update(ctx, pods)
		if len(t.running) == 0 && !waiting {
			_ = t.out.send("info", notice{Message: "waiting for ready pods"})
		}
		waiting = len(t.running) == 0

		select {
		case <-ctx.Done():
			return
		case <-keepOpen.C:
			if t.out.comment() != nil {
				return
			}
		case <-poll.C:
		}
	}
}

type tapPod struct {
	name string
	port int
}

func (t *tapRun) pods(ctx context.Context) ([]tapPod, error) {
	list, err := t.target.c.clientset.CoreV1().Pods(t.target.ns).List(ctx, metav1.ListOptions{
		LabelSelector: t.target.selector.String(),
	})
	if err != nil {
		return nil, err
	}
	var pods []tapPod
	for i := range list.Items {
		pod := &list.Items[i]
		if !podforward.Ready(pod) {
			continue
		}
		pods = append(pods, tapPod{name: pod.Name, port: t.portOf(pod)})
	}
	return pods, nil
}

func (t *tapRun) portOf(pod *corev1.Pod) int {
	if port, ok := t.target.ports[pod.Labels[tramv1alpha1.EngineLabel]]; ok {
		return port
	}
	return tramv1alpha1.DefaultAdminPort
}

func (t *tapRun) update(ctx context.Context, pods []tapPod) {
	for _, pod := range pods {
		if _, ok := t.running[pod.name]; ok {
			continue
		}
		podCtx, stop := context.WithCancel(ctx)
		t.running[pod.name] = stop
		t.wg.Go(func() {
			defer stop()
			t.tapPod(podCtx, pod)
		})
	}
	for name, stop := range t.running {
		if !slices.ContainsFunc(pods, func(p tapPod) bool { return p.name == name }) {
			stop()
			delete(t.running, name)
			_ = t.out.send("info", notice{Pod: name, Message: "pod is gone"})
		}
	}
}

func (t *tapRun) tapPod(ctx context.Context, pod tapPod) {
	address, err := podforward.Forward(ctx, t.target.c.config, t.target.c.clientset, t.target.ns, pod.name, pod.port)
	if err != nil {
		if ctx.Err() == nil {
			_ = t.out.send("info", notice{Pod: pod.name, Message: errorMessage(err)})
		}
		return
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		_ = t.out.send("info", notice{Pod: pod.name, Message: err.Error()})
		return
	}
	defer conn.Close()
	stream, err := v1.NewTapServiceClient(conn).TapStream(ctx, t.req)
	if err == nil {
		_ = t.out.send("info", notice{Pod: pod.name, Message: "tapping"})
	}
	for err == nil {
		var resp *v1.TapStreamResponse
		if resp, err = stream.Recv(); err == nil {
			err = t.write(pod.name, resp)
		}
	}
	if ctx.Err() != nil || errors.Is(err, io.EOF) {
		return
	}
	message := status.Convert(err).Message()
	if status.Code(err) == codes.Unimplemented {
		message = "the pod serves no taps on port " + strconv.Itoa(pod.port)
	}
	_ = t.out.send("info", notice{Pod: pod.name, Message: message})
}

func (t *tapRun) write(pod string, resp *v1.TapStreamResponse) error {
	t.mu.Lock()
	if t.limiter != nil && !t.limiter.Allow() {
		t.dropped += 1 + resp.GetDropped()
		t.mu.Unlock()
		return nil
	}
	dropped := t.dropped + resp.GetDropped()
	t.dropped = 0
	t.mu.Unlock()

	event, err := protojson.Marshal(resp)
	if err != nil {
		return err
	}
	return t.out.send("event", map[string]any{
		"pod": pod, "dropped": dropped, "event": json.RawMessage(event),
	})
}
