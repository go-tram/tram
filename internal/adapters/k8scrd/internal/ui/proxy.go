// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	tramv1alpha1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1alpha1"
)

// The proxy of [ADR 0021]: the UI's reads and writes of Kubernetes resources
// pass through to the API server, as the signed-in user. The manager decodes
// no resource; the API server's status code and answer are the UI's. What
// passes is the allowlist below: the routes of server.go register exactly its
// entries, the handler refuses a verb an entry does not allow, and no header
// of the request reaches the API server, so no identity but the user's does.
//
// [ADR 0021]: https://gotram.dev/decisions/0021-ui-proxies-the-kubernetes-api/

const (
	// querySet is how the UI switches a query parameter on.
	querySet   = "true"
	verbCreate = "create"
	verbGet    = "get"
	verbList   = "list"
	verbWatch  = "watch"
	verbUpdate = "update"
	verbPatch  = "patch"
	verbDelete = "delete"
)

// proxiedResource is one entry of the allowlist: a resource the UI reads
// from the API server, and for Engines and Streams also changes there.
type proxiedResource struct {
	gvr        schema.GroupVersionResource
	verbs      map[string]bool
	namespaced bool
}

// readOnly lets the UI list, watch and get a resource.
func readOnly(gvr schema.GroupVersionResource, namespaced bool) proxiedResource {
	return proxiedResource{gvr: gvr, namespaced: namespaced,
		verbs: map[string]bool{verbList: true, verbWatch: true, verbGet: true}}
}

// readWrite lets the UI also create, update, patch and delete.
func readWrite(gvr schema.GroupVersionResource) proxiedResource {
	res := readOnly(gvr, true)
	for _, verb := range []string{verbCreate, verbUpdate, verbPatch, verbDelete} {
		res.verbs[verb] = true
	}
	return res
}

// coreV1 names the resource of the core API, which has no group.
func coreV1(resource string) schema.GroupVersionResource {
	return schema.GroupVersionResource{Version: "v1", Resource: resource}
}

// proxied is the allowlist of [ADR 0021]. Extending it is a deliberate
// decision, tested like one.
//
//nolint:gochecknoglobals // The fixed allowlist the routes are built from.
var proxied = map[string]proxiedResource{
	// The resources the UI edits, as the user: Engines and Streams.
	"engines": readWrite(tramv1alpha1.GroupVersion.WithResource("engines")),
	"streams": readWrite(tramv1.GroupVersion.WithResource("streams")),
	// What the detail views read to show what became of a resource.
	"pods": readOnly(coreV1("pods"), true),
	"jobs": readOnly(
		schema.GroupVersionResource{Group: "batch", Version: "v1", Resource: "jobs"},
		true,
	),
	"persistentvolumeclaims": readOnly(coreV1("persistentvolumeclaims"), true),
	"events":                 readOnly(coreV1("events"), true),
	// The cluster's own, for picking a namespace and a storage class.
	"namespaces": readOnly(coreV1("namespaces"), false),
	"storageclasses": readOnly(
		schema.GroupVersionResource{Group: "storage.k8s.io", Version: "v1", Resource: "storageclasses"},
		false,
	),
}

// proxy answers requests for res by forwarding them to the API server as the
// signed-in user. It serves the routes server.go registers from the allowlist.
func (s *Server) proxy(res proxiedResource) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		verb := verbOf(r)
		if !res.verbs[verb] {
			writeError(w, http.StatusForbidden,
				fmt.Errorf("the proxy does not allow %s on %s", verb, res.gvr.Resource))
			return
		}
		httpClient, host, err := s.proxyClient(r)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		out, err := http.NewRequestWithContext(r.Context(), r.Method, s.apiURL(host, res, r), r.Body)
		if err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		passGzip := verb != verbWatch && acceptsGzip(r.Header)
		setRequestHeaders(out, r.Method, passGzip)
		//nolint:gosec // The URL is the manager's API server with the
		// allowlist's fixed paths; the values of the route are escaped.
		resp, err := httpClient.Do(out)
		if err != nil {
			writeError(w, http.StatusBadGateway, fmt.Errorf("reach the API server: %w", err))
			return
		}
		defer func() { _ = resp.Body.Close() }()
		setResponseHeaders(w.Header(), resp.Header, verb, passGzip)
		w.WriteHeader(resp.StatusCode)
		if verb == verbWatch {
			// A watch is a stream that goes on; flush every event so the
			// browser sees it as the API server sends it.
			copyFlushing(w, resp.Body)
			return
		}
		_, _ = io.Copy(w, resp.Body)
	}
}

// setRequestHeaders sets the headers of the request to the API server; none
// comes from the browser's request.
//
// The API server compresses large answers when asked to. With passGzip, the
// proxy asks for gzip itself and passes the compressed bytes on, as they are,
// to a browser that accepts gzip: the body stays the API server's, only
// smaller on the wire. A watch stays uncompressed, so every event reaches the
// browser as it is sent. Without passGzip, the HTTP client asks for gzip and
// unpacks the answer.
func setRequestHeaders(out *http.Request, method string, passGzip bool) {
	out.Header.Set("Accept", "application/json")
	if passGzip {
		out.Header.Set("Accept-Encoding", "gzip")
	}
	switch method {
	case http.MethodPost, http.MethodPut:
		out.Header.Set("Content-Type", "application/json")
	case http.MethodPatch:
		// The only patch the UI sends: a merge patch ([0020]).
		out.Header.Set("Content-Type", "application/merge-patch+json")
	}
}

// setResponseHeaders sets the headers of the answer to the browser from the
// API server's: its content type and, with passGzip, its encoding.
func setResponseHeaders(to, from http.Header, verb string, passGzip bool) {
	if ct := from.Get("Content-Type"); ct != "" {
		to.Set("Content-Type", ct)
	}
	if verb != verbWatch {
		to.Add("Vary", "Accept-Encoding")
	}
	if ce := from.Get("Content-Encoding"); passGzip && ce != "" {
		to.Set("Content-Encoding", ce)
	}
}

// acceptsGzip tells whether the request's Accept-Encoding allows gzip.
func acceptsGzip(h http.Header) bool {
	for _, value := range h.Values("Accept-Encoding") {
		for part := range strings.SplitSeq(value, ",") {
			coding, params, _ := strings.Cut(strings.TrimSpace(part), ";")
			if strings.EqualFold(strings.TrimSpace(coding), "gzip") &&
				strings.ReplaceAll(strings.TrimSpace(params), " ", "") != "q=0" {
				return true
			}
		}
	}
	return false
}

// verbOf is the Kubernetes verb the request stands for: the method of the
// route, a watch instead of a list when asked for, a get instead of a list
// when a name is part of the route.
func verbOf(r *http.Request) string {
	if r.URL.Query().Get("watch") == querySet {
		return verbWatch
	}
	switch r.Method {
	case http.MethodGet:
		if r.PathValue("name") != "" {
			return verbGet
		}
		return verbList
	case http.MethodPost:
		return verbCreate
	case http.MethodPut:
		return verbUpdate
	case http.MethodPatch:
		return verbPatch
	case http.MethodDelete:
		return verbDelete
	default:
		return strings.ToLower(r.Method)
	}
}

// forwarded are the query parameters the proxy passes on: the filtering and
// pagination of lists and watches, which the API server validates itself.
//
//nolint:gochecknoglobals // The fixed set of parameters the proxy passes.
var forwarded = []string{
	"labelSelector", "fieldSelector", "resourceVersion",
	"allowWatchBookmarks", "sendInitialEvents", "timeoutSeconds", "limit", "continue",
}

// apiURL is the API server's address of the request: the resource of res in
// the namespace of the route, with the parameters the proxy forwards.
func (s *Server) apiURL(host string, res proxiedResource, r *http.Request) string {
	var b strings.Builder
	b.WriteString(strings.TrimSuffix(host, "/"))
	if res.gvr.Group == "" {
		b.WriteString("/api/" + res.gvr.Version)
	} else {
		b.WriteString("/apis/" + res.gvr.Group + "/" + res.gvr.Version)
	}
	b.WriteString("/")
	if ns := r.PathValue("ns"); res.namespaced && ns != "" {
		// A path value may decode to a string with slashes; escaping keeps
		// it one segment of the API server's path too.
		b.WriteString("namespaces/" + url.PathEscape(ns) + "/")
	}
	b.WriteString(res.gvr.Resource)
	if name := r.PathValue("name"); name != "" {
		b.WriteString("/" + url.PathEscape(name))
	}

	q := url.Values{}
	for _, name := range forwarded {
		if value := r.URL.Query().Get(name); value != "" {
			q.Set(name, value)
		}
	}
	switch verbOf(r) {
	case verbWatch:
		q.Set("watch", querySet)
	case verbCreate, verbUpdate, verbPatch:
		// Unknown fields are refused ([0020]), and what the UI's checks send
		// as a dry run reaches the API server as its value.
		q.Set("fieldValidation", "Strict")
		if r.URL.Query().Get("dryRun") == querySet {
			q.Set("dryRun", "All")
		}
	case verbDelete:
		q.Set("propagationPolicy", "Background")
		if r.URL.Query().Get("dryRun") == querySet {
			q.Set("dryRun", "All")
		}
	}
	if encoded := q.Encode(); encoded != "" {
		b.WriteString("?" + encoded)
	}
	return b.String()
}

// watchBuffer is how much of a watch's answer copyFlushing reads at once.
const watchBuffer = 32 * 1024

// copyFlushing writes what it reads to w as it reads it, so a stream of
// events arrives as a stream of events and not as one answer at its end.
func copyFlushing(w http.ResponseWriter, body io.Reader) {
	rc := http.NewResponseController(w)
	buf := make([]byte, watchBuffer)
	for {
		n, err := body.Read(buf)
		if n > 0 {
			if _, wErr := w.Write(buf[:n]); wErr != nil {
				return
			}
			_ = rc.Flush()
		}
		if err != nil {
			return
		}
	}
}

// proxyClient answers with an HTTP client that talks to the API server as the
// identity of the request, and the API server's host.
func (s *Server) proxyClient(r *http.Request) (*http.Client, string, error) {
	config := rest.CopyConfig(s.kube.base)
	if id := identityFrom(r.Context()); id.Impersonate {
		config.Impersonate = rest.ImpersonationConfig{UserName: id.User, Groups: id.Groups}
	}
	httpClient, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, "", errors.New("build the client of the proxy: " + err.Error())
	}
	return httpClient, config.Host, nil
}
