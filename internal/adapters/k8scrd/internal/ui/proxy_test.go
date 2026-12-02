// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui_test

import (
	"bufio"
	"compress/gzip"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"
)

// capturedRequest is what the proxy forwarded to the API server, which in
// these tests is a fake.
type capturedRequest struct {
	method string
	path   string
	// impersonated are the Impersonate-* headers of the request.
	impersonated map[string]string
	contentType  string
	body         string
	// acceptEncoding is the Accept-Encoding the API server was asked with.
	acceptEncoding string
}

// fakeAPI stands in for the API server: it answers apiBody and records what
// the proxy sent.
type fakeAPI struct {
	mu       sync.Mutex
	requests []capturedRequest
	apiBody  string
	// serve answers the request; without it, apiBody is the answer.
	serve func(w http.ResponseWriter)
	// compress answers with gzip when asked to, as the API server does with
	// large answers.
	compress bool
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	data, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.requests = append(f.requests, capturedRequest{
		method:       r.Method,
		path:         r.URL.RequestURI(),
		impersonated: impersonated(r.Header),
		contentType:  r.Header.Get("Content-Type"),
		body:         string(data),

		acceptEncoding: r.Header.Get("Accept-Encoding"),
	})
	f.mu.Unlock()
	if f.serve != nil {
		f.serve(w)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if f.compress && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") {
		w.Header().Set("Content-Encoding", "gzip")
		w.WriteHeader(http.StatusOK)
		zw := gzip.NewWriter(w)
		_, _ = zw.Write([]byte(f.apiBody))
		_ = zw.Close()
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(f.apiBody))
}

// impersonated collects the Impersonate-* headers of h.
func impersonated(h http.Header) map[string]string {
	out := map[string]string{}
	for name, values := range h {
		if strings.HasPrefix(name, "Impersonate-") {
			out[name] = strings.Join(values, ",")
		}
	}
	return out
}

func (f *fakeAPI) last() capturedRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return capturedRequest{}
	}
	return f.requests[len(f.requests)-1]
}

func (f *fakeAPI) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.requests)
}

// proxyServer is a UI whose API server is the fake f.
func proxyServer(t *testing.T, f *fakeAPI) *ui.Server {
	t.Helper()
	api := httptest.NewServer(f)
	t.Cleanup(api.Close)
	s, err := ui.New(proxyOptions(), &rest.Config{Host: api.URL}, runtime.NewScheme(), nil,
		slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return s
}

// proxied sends path to the UI as ada of the group ops.
func proxied(t *testing.T, s *ui.Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := asUser(httptest.NewRequest(method, path, strings.NewReader(body)), "ada", "ops")
	req.Header.Set(ui.CSRFHeader, "1")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	return rec
}

func TestProxyForwardsAsTheSignedInUser(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{apiBody: `{"kind":"StreamList","items":[]}`}
	s := proxyServer(t, f)

	rec := proxied(t, s, http.MethodGet, "/api/namespaces/default/streams?labelSelector=engine.tram.io%2Fx", "")
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, f.apiBody, rec.Body.String())
	assert.Equal(t, "application/json", rec.Header().Get("Content-Type"))

	sent := f.last()
	assert.Equal(t, http.MethodGet, sent.method)
	assert.Equal(t, "/apis/io.tram.core/v1/namespaces/default/streams?labelSelector=engine.tram.io%2Fx", sent.path)
	assert.Equal(t, map[string]string{"Impersonate-User": "ada", "Impersonate-Group": "ops"}, sent.impersonated,
		"the proxy forwards as the signed-in user, with no header of the browser")
}

func TestProxyWritesThrough(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{apiBody: `{"kind":"Stream"}`}
	s := proxyServer(t, f)

	rec := proxied(t, s, http.MethodPost, "/api/namespaces/default/streams?dryRun=true",
		`{"kind":"Stream","metadata":{"name":"s"}}`)
	assert.Equal(t, http.StatusOK, rec.Code)

	sent := f.last()
	assert.Equal(t, http.MethodPost, sent.method)
	assert.Equal(t, "application/json", sent.contentType)
	assert.Equal(t, "/apis/io.tram.core/v1/namespaces/default/streams?dryRun=All&fieldValidation=Strict", sent.path)
	assert.JSONEq(t, `{"kind":"Stream","metadata":{"name":"s"}}`, sent.body)
}

func TestTheAllowlistAllowsWhatItRegisters(t *testing.T) {
	t.Parallel()
	for _, verb := range []string{"list", "watch", "get", "create", "update", "patch", "delete"} {
		assert.True(t, ui.ProxyAllows("streams", verb), "streams "+verb)
		assert.True(t, ui.ProxyAllows("engines", verb), "engines "+verb)
	}
	// What the detail views read is read-only, and the cluster's own too.
	for _, plural := range []string{
		"pods", "jobs", "persistentvolumeclaims", "events", "namespaces", "storageclasses",
	} {
		for _, verb := range []string{"create", "update", "patch", "delete"} {
			assert.False(t, ui.ProxyAllows(plural, verb), plural+" "+verb)
		}
	}
	assert.False(t, ui.ProxyAllows("deployments", "list"), "no resource outside the allowlist passes")
}

func TestProxyListsPodsOfEveryNamespace(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{apiBody: `{"kind":"PodList","items":[]}`}
	s := proxyServer(t, f)

	// The engines page reads the pods of all Engines at once, for the
	// version of each Engine's instances.
	rec := proxied(t, s, http.MethodGet, "/api/pods?labelSelector=tram.io%2Fengine", "")
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, f.apiBody, rec.Body.String())

	sent := f.last()
	assert.Equal(t, "/api/v1/pods?labelSelector=tram.io%2Fengine", sent.path,
		"a pods list without a namespace reads the whole collection")
}

func TestProxyRefusesWhatTheAllowlistDoesNotAllow(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{}
	s := proxyServer(t, f)

	// pods are read-only in the allowlist: the route for their deletes does
	// not exist, and no request reaches the API server.
	rec := proxied(t, s, http.MethodDelete, "/api/namespaces/default/pods/x", "")
	assert.Equal(t, http.StatusMethodNotAllowed, rec.Code)
	assert.Zero(t, f.count(), "a refused request never reaches the API server")

	// A route the allowlist has no entry for does not exist.
	rec = proxied(t, s, http.MethodGet, "/api/namespaces/default/deployments", "")
	assert.Equal(t, http.StatusNotFound, rec.Code)
	assert.Zero(t, f.count())
}

func TestProxyStreamsWatchEventsAsTheyArrive(t *testing.T) {
	t.Parallel()
	// sentFirst closes when the fake has flushed the first event; the
	// second one comes only after a while. A watch that buffers its answer
	// delivers both at once, at the end.
	sentFirst := make(chan struct{})
	f := &fakeAPI{serve: func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"type":"ADDED"}` + "\n"))
		w.(http.Flusher).Flush()
		close(sentFirst)
		time.Sleep(400 * time.Millisecond)
		_, _ = w.Write([]byte(`{"type":"MODIFIED"}` + "\n"))
		w.(http.Flusher).Flush()
	}}
	s := proxyServer(t, f)
	uiSrv := httptest.NewServer(s)
	t.Cleanup(uiSrv.Close)

	req, err := http.NewRequest(http.MethodGet, uiSrv.URL+"/api/namespaces/default/streams?watch=true", nil)
	require.NoError(t, err)
	asUser(req, "ada")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	assert.Equal(t, "application/json", resp.Header.Get("Content-Type"))

	lines := bufio.NewReader(resp.Body)
	line, err := lines.ReadString('\n')
	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"ADDED"}`, strings.TrimSpace(line))
	select {
	case <-sentFirst:
	default:
		t.Fatal("the first event was buffered until the stream ended")
	}

	line, err = lines.ReadString('\n')
	require.NoError(t, err)
	assert.JSONEq(t, `{"type":"MODIFIED"}`, strings.TrimSpace(line))
}

// A browser that accepts gzip gets the API server's compressed answer as it
// is; one that does not gets it unpacked.
func TestProxyPassesCompressedAnswers(t *testing.T) {
	t.Parallel()
	const body = `{"kind":"StreamList","items":[]}`
	cases := []struct {
		name           string
		acceptEncoding string
		compressed     bool
	}{
		{name: "gzip", acceptEncoding: "gzip, deflate, br", compressed: true},
		{name: "gzip with a weight", acceptEncoding: "br;q=1.0, gzip;q=0.8", compressed: true},
		{name: "gzip refused", acceptEncoding: "gzip;q=0", compressed: false},
		{name: "no gzip", acceptEncoding: "br", compressed: false},
		{name: "nothing", acceptEncoding: "", compressed: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := &fakeAPI{apiBody: body, compress: true}
			s := proxyServer(t, f)

			req := asUser(httptest.NewRequest(http.MethodGet, "/api/namespaces/default/streams", nil), "ada", "ops")
			req.Header.Set(ui.CSRFHeader, "1")
			if tc.acceptEncoding != "" {
				req.Header.Set("Accept-Encoding", tc.acceptEncoding)
			}
			rec := httptest.NewRecorder()
			s.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			assert.Contains(t, rec.Header().Values("Vary"), "Accept-Encoding")
			if !tc.compressed {
				assert.Empty(t, rec.Header().Get("Content-Encoding"))
				assert.JSONEq(t, body, rec.Body.String())
				return
			}
			assert.Equal(t, "gzip", rec.Header().Get("Content-Encoding"))
			assert.Equal(t, "gzip", f.last().acceptEncoding)
			zr, err := gzip.NewReader(rec.Body)
			require.NoError(t, err)
			unpacked, err := io.ReadAll(zr)
			require.NoError(t, err)
			assert.JSONEq(t, body, string(unpacked), "the body stays the API server's")
		})
	}
}

// A watch stays uncompressed, so every event reaches the browser as it is
// sent.
func TestProxyDoesNotCompressWatches(t *testing.T) {
	t.Parallel()
	f := &fakeAPI{apiBody: `{"type":"ADDED","object":{}}`, compress: true}
	s := proxyServer(t, f)

	req := asUser(httptest.NewRequest(http.MethodGet, "/api/namespaces/default/streams?watch=true", nil), "ada", "ops")
	req.Header.Set(ui.CSRFHeader, "1")
	req.Header.Set("Accept-Encoding", "gzip")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Header().Get("Content-Encoding"))
	assert.JSONEq(t, f.apiBody, rec.Body.String())
}
