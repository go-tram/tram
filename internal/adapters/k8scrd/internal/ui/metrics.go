// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/podforward"
)

const (
	// defaultHTTPPort is the port of an Engine's HTTP API, which serves
	// /metrics, if the Engine sets none.
	defaultHTTPPort = 8080
	// scrapeTimeout bounds the port forward and the scrape of one pod.
	scrapeTimeout = 8 * time.Second
	// maxScrape bounds the metrics read from one pod.
	maxScrape = 16 << 20

	metricRecords    = "tram_node_records_total"
	metricRecordsOut = "tram_node_records_out_total"
	metricDuration   = "tram_node_duration_seconds"
	outcomeRejected  = "rejected"
	outcomeError     = "error"
	// keyItems is the key of a list in the answers of the UI's API.
	keyItems = "items"
)

// nodeCounts are the counters of a component, summed over the pods. A
// counter the pods do not have, e.g. because the Stream's metrics turn it
// off, is left out.
type nodeCounts struct {
	In     *float64 `json:"in,omitempty"`
	Out    *float64 `json:"out,omitempty"`
	Events *float64 `json:"events,omitempty"`
	Failed *float64 `json:"failed,omitempty"`
}

type streamMetrics struct {
	Pods     int                    `json:"pods"`
	Nodes    map[string]*nodeCounts `json:"nodes"`
	Problems []string               `json:"problems,omitempty"`
}

// streamMetricsOf answers the counters of a Stream's components, read from
// /metrics of every ready pod of its Engines through port forwards as the
// user, like the tap. The UI computes rates from two readings.
func (s *Server) streamMetricsOf(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	ns, name := r.PathValue("ns"), r.PathValue("name")
	target, err := streamTarget(r.Context(), c, ns, name, func(e *tramv1alpha1.Engine) int {
		if e.Spec.Runtime.API.HTTPPort != 0 {
			return int(e.Spec.Runtime.API.HTTPPort)
		}
		return defaultHTTPPort
	})
	if err != nil {
		writeKubeError(w, err)
		return
	}
	list, err := c.clientset.CoreV1().Pods(ns).List(r.Context(), metav1.ListOptions{
		LabelSelector: target.selector.String(),
	})
	if err != nil {
		writeKubeError(w, err)
		return
	}

	out := streamMetrics{Nodes: map[string]*nodeCounts{}}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range list.Items {
		pod := &list.Items[i]
		if !podforward.Ready(pod) {
			continue
		}
		out.Pods++
		port, ok := target.ports[pod.Labels[tramv1alpha1.EngineLabel]]
		if !ok {
			port = defaultHTTPPort
		}
		wg.Go(func() {
			families, scrapeErr := scrape(r.Context(), target, pod.Name, port)
			mu.Lock()
			defer mu.Unlock()
			if scrapeErr != nil {
				out.Problems = append(out.Problems, fmt.Sprintf("%s: %s", pod.Name, errorMessage(scrapeErr)))
				return
			}
			addCounts(out.Nodes, families, ns+"."+name)
		})
	}
	wg.Wait()
	slices.Sort(out.Problems)
	writeJSON(w, http.StatusOK, out)
}

func scrape(ctx context.Context, target *tapTarget, pod string, port int) (map[string]*dto.MetricFamily, error) {
	ctx, cancel := context.WithTimeout(ctx, scrapeTimeout)
	defer cancel()
	address, err := podforward.Forward(ctx, target.c.config, target.c.clientset, target.ns, pod, port)
	if err != nil {
		return nil, err
	}
	// The address is the local end of the port forward, 127.0.0.1.
	url := "http://" + address + "/metrics"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil) //nolint:gosec // the port forward
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "text/plain;version=0.0.4")
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // the local end of the port forward
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("/metrics on port %d answered %s", port, resp.Status)
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	return parser.TextToMetricFamilies(io.LimitReader(resp.Body, maxScrape))
}

// addCounts adds the counters of stream's components in families to nodes.
func addCounts(nodes map[string]*nodeCounts, families map[string]*dto.MetricFamily, stream string) {
	add := func(node string, field func(*nodeCounts) **float64, value float64) {
		counts := nodes[node]
		if counts == nil {
			counts = &nodeCounts{}
			nodes[node] = counts
		}
		p := field(counts)
		if *p == nil {
			*p = new(float64)
		}
		**p += value
	}
	each := func(name string, fn func(node string, labels map[string]string, m *dto.Metric)) {
		family := families[name]
		if family == nil {
			return
		}
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["stream"] == stream && labels["node"] != "" {
				fn(labels["node"], labels, m)
			}
		}
	}
	each(metricRecords, func(node string, _ map[string]string, m *dto.Metric) {
		add(node, func(c *nodeCounts) **float64 { return &c.In }, m.GetCounter().GetValue())
	})
	each(metricRecordsOut, func(node string, _ map[string]string, m *dto.Metric) {
		add(node, func(c *nodeCounts) **float64 { return &c.Out }, m.GetCounter().GetValue())
	})
	each(metricDuration, func(node string, labels map[string]string, m *dto.Metric) {
		count := float64(m.GetHistogram().GetSampleCount())
		add(node, func(c *nodeCounts) **float64 { return &c.Events }, count)
		// Failed are events refused for good or that failed; a client that
		// gave up (cancelled) is not the node's failure.
		failed := 0.0
		if labels["outcome"] == outcomeRejected || labels["outcome"] == outcomeError {
			failed = count
		}
		add(node, func(c *nodeCounts) **float64 { return &c.Failed }, failed)
	})
}

// storageClasses lists the StorageClasses of the cluster for the storage of
// an Engine; a user who may not list them types a class.
func (s *Server) storageClasses(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	type class struct {
		Name    string `json:"name"`
		Default bool   `json:"default"`
	}
	list, err := c.clientset.StorageV1().StorageClasses().List(r.Context(), metav1.ListOptions{})
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{keyItems: []class{}, "error": errorMessage(err)})
		return
	}
	items := make([]class, 0, len(list.Items))
	for _, sc := range list.Items {
		items = append(items, class{
			Name:    sc.Name,
			Default: sc.Annotations["storageclass.kubernetes.io/is-default-class"] == "true",
		})
	}
	slices.SortFunc(items, func(a, b class) int { return strings.Compare(a.Name, b.Name) })
	writeJSON(w, http.StatusOK, map[string]any{keyItems: items})
}
