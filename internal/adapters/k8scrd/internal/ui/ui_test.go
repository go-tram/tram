// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/ui"
)

func proxyOptions() ui.Options {
	return ui.Options{Address: "127.0.0.1:8443", Auth: ui.AuthProxy}
}

func newServer(t *testing.T, opts ui.Options) *ui.Server {
	t.Helper()
	s, err := ui.New(opts, &rest.Config{Host: "https://127.0.0.1:1"}, runtime.NewScheme(), nil,
		slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return s
}

// asUser sets the headers with which oauth2-proxy names the signed-in user.
func asUser(req *http.Request, user string, groups ...string) *http.Request {
	req.Header.Set("X-Forwarded-User", user)
	if len(groups) > 0 {
		req.Header.Set("X-Forwarded-Groups", strings.Join(groups, ","))
	}
	return req
}

func TestOptionsValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*ui.Options)
		wantErr error
	}{
		{name: "proxy on loopback", mutate: func(*ui.Options) {}},
		{name: "proxy on localhost", mutate: func(o *ui.Options) { o.Address = "localhost:8443" }},
		{name: "proxy on IPv6 loopback", mutate: func(o *ui.Options) { o.Address = "[::1]:8443" }},
		{name: "no address", mutate: func(o *ui.Options) { o.Address = "" }, wantErr: ui.ErrNoAddress},
		{
			name:    "proxy on all interfaces",
			mutate:  func(o *ui.Options) { o.Address = ":8443" },
			wantErr: ui.ErrAuthOpen,
		},
		{
			name:    "proxy on a pod address",
			mutate:  func(o *ui.Options) { o.Address = "10.0.0.5:8443" },
			wantErr: ui.ErrAuthOpen,
		},
		{name: "none on loopback", mutate: func(o *ui.Options) { o.Auth = ui.AuthNone }},
		{
			name:    "none on all interfaces",
			mutate:  func(o *ui.Options) { o.Auth = ui.AuthNone; o.Address = ":8443" },
			wantErr: ui.ErrAuthOpen,
		},
		{name: "oidc is gone", mutate: func(o *ui.Options) { o.Auth = "oidc" }, wantErr: ui.ErrAuthGone},
		{name: "unknown", mutate: func(o *ui.Options) { o.Auth = "basic" }, wantErr: ui.ErrUnknownAuth},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts := proxyOptions()
			tt.mutate(&opts)
			err := opts.Validate()
			if tt.wantErr == nil {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, tt.wantErr)
			}
		})
	}
}

func TestIdentityFromTheProxyHeaders(t *testing.T) {
	t.Parallel()

	req := asUser(httptest.NewRequest(http.MethodGet, "/api/session", nil), " ada@example.com ", "ops", " ", "dev ")
	user, groups, impersonate := ui.ProxyUser(req)
	assert.Equal(t, "ada@example.com", user)
	assert.Equal(t, []string{"ops", "dev"}, groups, "empty groups are dropped, names trimmed")
	assert.True(t, impersonate)

	req = asUser(httptest.NewRequest(http.MethodGet, "/api/session", nil), "ada", "ops")
	req.Header.Add("X-Forwarded-Groups", "dev,qa")
	_, groups, _ = ui.ProxyUser(req)
	assert.Equal(t, []string{"ops", "dev", "qa"}, groups, "a group per header line, or several per line")

	_, _, ok := ui.ProxyUser(httptest.NewRequest(http.MethodGet, "/api/session", nil))
	assert.False(t, ok, "without the headers there is no user")
}

func TestAPINeedsAUser(t *testing.T) {
	t.Parallel()
	s := newServer(t, proxyOptions())

	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/session", nil))
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, asUser(httptest.NewRequest(http.MethodGet, "/api/session", nil), "ada", "ops"))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"user":"ada","groups":["ops"],"auth":"proxy"}`, rec.Body.String())
}

func TestChangesNeedTheCSRFHeader(t *testing.T) {
	t.Parallel()
	s := newServer(t, proxyOptions())

	req := asUser(httptest.NewRequest(http.MethodDelete, "/api/namespaces/default/streams/x", nil), "ada")
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), ui.CSRFHeader)
}

func TestSecurityHeadersAndSPAFallback(t *testing.T) {
	t.Parallel()
	s := newServer(t, proxyOptions())
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/streams/default/x", nil))
	assert.Contains(t, rec.Header().Get("Content-Security-Policy"), "frame-ancestors 'none'")
	assert.Equal(t, "nosniff", rec.Header().Get("X-Content-Type-Options"))
	// Either the built UI or the hint how to build it.
	if rec.Code == http.StatusOK {
		assert.True(t, strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html"))
	} else {
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
		assert.Contains(t, rec.Body.String(), "task ui:build")
	}
}
