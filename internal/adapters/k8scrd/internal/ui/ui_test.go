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

func oidcOptions(key []byte) ui.Options {
	return ui.Options{
		Address:    ":8443",
		Auth:       ui.AuthOIDC,
		SessionKey: key,
		OIDC: ui.OIDCOptions{
			IssuerURL:   "https://issuer.example.com",
			ClientID:    "tram",
			RedirectURL: "https://tram.example.com/auth/callback",
		},
	}
}

func newServer(t *testing.T, opts ui.Options) *ui.Server {
	t.Helper()
	s, err := ui.New(opts, &rest.Config{Host: "https://127.0.0.1:1"}, runtime.NewScheme(), nil,
		slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return s
}

func TestOptionsValidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		mutate  func(*ui.Options)
		wantErr error
	}{
		{name: "oidc", mutate: func(*ui.Options) {}},
		{name: "no address", mutate: func(o *ui.Options) { o.Address = "" }, wantErr: ui.ErrNoAddress},
		{
			name:    "oidc without client",
			mutate:  func(o *ui.Options) { o.OIDC.ClientID = "" },
			wantErr: ui.ErrOIDCIncomplete,
		},
		{name: "none on loopback", mutate: func(o *ui.Options) { o.Auth = ui.AuthNone; o.Address = "127.0.0.1:8443" }},
		{name: "none on localhost", mutate: func(o *ui.Options) { o.Auth = ui.AuthNone; o.Address = "localhost:8443" }},
		{
			name: "none on all interfaces", mutate: func(o *ui.Options) { o.Auth = ui.AuthNone; o.Address = ":8443" },
			wantErr: ui.ErrAuthNoneOpen,
		},
		{
			name:    "none on a pod address",
			mutate:  func(o *ui.Options) { o.Auth = ui.AuthNone; o.Address = "10.0.0.5:8443" },
			wantErr: ui.ErrAuthNoneOpen,
		},
		{name: "unknown", mutate: func(o *ui.Options) { o.Auth = "basic" }, wantErr: ui.ErrUnknownAuth},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			opts := oidcOptions(nil)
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

func TestIdentityOfClaims(t *testing.T) {
	t.Parallel()
	opts := ui.OIDCOptions{UsernamePrefix: "oidc:", GroupsPrefix: "oidc:"}

	user, groups, err := ui.IdentityOf(opts, map[string]any{
		"email": "ada@example.com", "email_verified": true, "groups": []any{"ops", "dev", 7, ""},
	})
	require.NoError(t, err)
	assert.Equal(t, "oidc:ada@example.com", user)
	assert.Equal(t, []string{"oidc:ops", "oidc:dev"}, groups, "non-strings and empty groups are dropped")

	_, _, err = ui.IdentityOf(opts, map[string]any{"email": "ada@example.com", "email_verified": false})
	require.Error(t, err, "an unverified email is no identity")

	_, _, err = ui.IdentityOf(opts, map[string]any{"sub": "123"})
	require.Error(t, err, "the username claim is required")

	user, groups, err = ui.IdentityOf(ui.OIDCOptions{UsernameClaim: "preferred_username", GroupsClaim: "roles"},
		map[string]any{"preferred_username": "ada", "roles": "admin"})
	require.NoError(t, err)
	assert.Equal(t, "ada", user)
	assert.Equal(t, []string{"admin"}, groups, "a single group may be a string")
}

func TestSafeReturn(t *testing.T) {
	t.Parallel()
	for path, want := range map[string]string{
		"/streams/a/b?x=1":         "/streams/a/b?x=1",
		"":                         "/",
		"https://evil.example.com": "/",
		"//evil.example.com":       "/",
		"/\\evil.example.com":      "/",
	} {
		assert.Equal(t, want, ui.SafeReturn(path), path)
	}
}

func TestAPINeedsASession(t *testing.T) {
	t.Parallel()
	key := []byte("key")
	s := newServer(t, oidcOptions(key))

	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/session", nil))
	assert.Equal(t, http.StatusUnauthorized, rec.Code)

	other, err := ui.SessionCookie([]byte("other key"), "mallory")
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodGet, "/api/session", nil)
	req.AddCookie(other)
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code, "a cookie of another key is no session")

	cookie, err := ui.SessionCookie(key, "ada", "ops")
	require.NoError(t, err)
	req = httptest.NewRequest(http.MethodGet, "/api/session", nil)
	req.AddCookie(cookie)
	rec = httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	require.Equal(t, http.StatusOK, rec.Code)
	assert.JSONEq(t, `{"user":"ada","groups":["ops"],"auth":"oidc"}`, rec.Body.String())
}

func TestChangesNeedTheCSRFHeader(t *testing.T) {
	t.Parallel()
	key := []byte("key")
	s := newServer(t, oidcOptions(key))
	cookie, err := ui.SessionCookie(key, "ada")
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodDelete, "/api/namespaces/default/streams/x", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	s.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Contains(t, rec.Body.String(), ui.CSRFHeader)
}

func TestSecurityHeadersAndSPAFallback(t *testing.T) {
	t.Parallel()
	s := newServer(t, oidcOptions(nil))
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
