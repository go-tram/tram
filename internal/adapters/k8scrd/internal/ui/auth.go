// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coreos/go-oidc/v3/oidc"
	"golang.org/x/oauth2"
)

type ctxKey struct{}

const (
	claimEmail  = "email"
	claimGroups = "groups"
	// randomBytes is the entropy of the state and nonce of a sign-in.
	randomBytes = 24
)

// identityFrom returns the identity the middleware put into ctx.
func identityFrom(ctx context.Context) identity {
	id, _ := ctx.Value(ctxKey{}).(identity)
	return id
}

// authenticator signs users in and finds the identity of requests.
type authenticator struct {
	mode    AuthMode
	opts    OIDCOptions
	ttl     time.Duration
	cookies *cookies
	logger  *slog.Logger

	// The provider is discovered on the first sign-in and again after a
	// failure, so the manager starts while the provider is unreachable.
	mu       sync.Mutex
	provider *oidc.Provider
}

// identify returns the identity of r, or errNoSession.
func (a *authenticator) identify(r *http.Request) (identity, error) {
	if a.mode == AuthNone {
		return identity{User: "manager"}, nil
	}
	var id identity
	if err := a.cookies.get(r, sessionCookie, &id); err != nil {
		return identity{}, err
	}
	if time.Now().Unix() >= id.Expires || id.User == "" {
		return identity{}, errNoSession
	}
	id.Impersonate = true
	return id, nil
}

func (a *authenticator) oidcProvider(ctx context.Context) (*oidc.Provider, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.provider != nil {
		return a.provider, nil
	}
	// The provider keeps using this context to fetch its keys, so it must not
	// end with the request.
	provider, err := oidc.NewProvider(context.WithoutCancel(ctx), a.opts.IssuerURL)
	if err != nil {
		return nil, fmt.Errorf("discover OIDC provider %s: %w", a.opts.IssuerURL, err)
	}
	a.provider = provider
	return provider, nil
}

func (a *authenticator) oauth2Config(provider *oidc.Provider) *oauth2.Config {
	scopes := a.opts.Scopes
	if len(scopes) == 0 {
		scopes = []string{oidc.ScopeOpenID, claimEmail, "profile", claimGroups}
	}
	return &oauth2.Config{
		ClientID:     a.opts.ClientID,
		ClientSecret: a.opts.ClientSecret,
		RedirectURL:  a.opts.RedirectURL,
		Endpoint:     provider.Endpoint(),
		Scopes:       scopes,
	}
}

// login redirects to the provider.
func (a *authenticator) login(w http.ResponseWriter, r *http.Request) {
	if a.mode == AuthNone {
		http.Redirect(w, r, "/", http.StatusFound)
		return
	}
	provider, err := a.oidcProvider(r.Context())
	if err != nil {
		a.logger.ErrorContext(r.Context(), "OIDC sign-in failed", slog.Any("error", err))
		http.Error(w, "the OIDC provider is not reachable", http.StatusBadGateway)
		return
	}
	state := loginState{
		State:    randomString(),
		Nonce:    randomString(),
		Verifier: oauth2.GenerateVerifier(),
		ReturnTo: safeReturn(r.URL.Query().Get("return")),
		Expires:  time.Now().Add(loginTTL).Unix(),
	}
	if err = a.cookies.set(w, loginCookie, state, time.Now().Add(loginTTL)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	url := a.oauth2Config(provider).AuthCodeURL(state.State,
		oidc.Nonce(state.Nonce), oauth2.S256ChallengeOption(state.Verifier))
	http.Redirect(w, r, url, http.StatusFound)
}

// callback finishes the sign-in and sets the session cookie.
func (a *authenticator) callback(w http.ResponseWriter, r *http.Request) {
	id, returnTo, err := a.exchange(w, r)
	if err != nil {
		a.logger.WarnContext(r.Context(), "OIDC sign-in failed", slog.Any("error", err))
		http.Error(w, "sign-in failed: "+err.Error(), http.StatusUnauthorized)
		return
	}
	if err = a.cookies.set(w, sessionCookie, id, time.Unix(id.Expires, 0)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	a.logger.InfoContext(r.Context(), "Signed in to the UI", slog.String("user", id.User))
	// returnTo comes from the authenticated login cookie and is checked again.
	http.Redirect(w, r, safeReturn(returnTo), http.StatusFound) //nolint:gosec // safeReturn keeps it on this site.
}

var errLogin = errors.New("invalid sign-in")

func (a *authenticator) exchange(w http.ResponseWriter, r *http.Request) (identity, string, error) {
	var state loginState
	if err := a.cookies.get(r, loginCookie, &state); err != nil || time.Now().Unix() >= state.Expires {
		return identity{}, "", fmt.Errorf("%w: the sign-in took too long or was started elsewhere", errLogin)
	}
	a.cookies.clear(w, loginCookie)
	query := r.URL.Query()
	if query.Get("state") != state.State {
		return identity{}, "", fmt.Errorf("%w: state does not match", errLogin)
	}
	if e := query.Get("error"); e != "" {
		return identity{}, "", fmt.Errorf("%w: %s: %s", errLogin, e, query.Get("error_description"))
	}
	provider, err := a.oidcProvider(r.Context())
	if err != nil {
		return identity{}, "", err
	}
	token, err := a.oauth2Config(provider).Exchange(r.Context(), query.Get("code"),
		oauth2.VerifierOption(state.Verifier))
	if err != nil {
		return identity{}, "", fmt.Errorf("exchange code: %w", err)
	}
	raw, ok := token.Extra("id_token").(string)
	if !ok {
		return identity{}, "", fmt.Errorf("%w: no ID token", errLogin)
	}
	idToken, err := provider.Verifier(&oidc.Config{ClientID: a.opts.ClientID}).Verify(r.Context(), raw)
	if err != nil {
		return identity{}, "", fmt.Errorf("verify ID token: %w", err)
	}
	if idToken.Nonce != state.Nonce {
		return identity{}, "", fmt.Errorf("%w: nonce does not match", errLogin)
	}
	var claims map[string]any
	if err = idToken.Claims(&claims); err != nil {
		return identity{}, "", err
	}
	id, err := a.identityOf(claims)
	if err != nil {
		return identity{}, "", err
	}
	return id, state.ReturnTo, nil
}

// identityOf maps the claims of an ID token to the user and groups to
// impersonate.
func (a *authenticator) identityOf(claims map[string]any) (identity, error) {
	usernameClaim := a.opts.UsernameClaim
	if usernameClaim == "" {
		usernameClaim = claimEmail
	}
	user, _ := claims[usernameClaim].(string)
	if user == "" {
		return identity{}, fmt.Errorf("%w: the ID token has no claim %q", errLogin, usernameClaim)
	}
	if usernameClaim == claimEmail {
		// Like the API server, accept an email only if it is verified, when
		// the provider says.
		if verified, present := claims["email_verified"].(bool); present && !verified {
			return identity{}, fmt.Errorf("%w: the email %s is not verified", errLogin, user)
		}
	}
	id := identity{User: a.opts.UsernamePrefix + user, Expires: time.Now().Add(a.ttl).Unix()}
	groupsClaim := a.opts.GroupsClaim
	if groupsClaim == "" {
		groupsClaim = claimGroups
	}
	switch groups := claims[groupsClaim].(type) {
	case []any:
		for _, g := range groups {
			if name, ok := g.(string); ok && name != "" {
				id.Groups = append(id.Groups, a.opts.GroupsPrefix+name)
			}
		}
	case string:
		id.Groups = append(id.Groups, a.opts.GroupsPrefix+groups)
	}
	return id, nil
}

func (a *authenticator) logout(w http.ResponseWriter, _ *http.Request) {
	a.cookies.clear(w, sessionCookie)
	w.WriteHeader(http.StatusNoContent)
}

func randomString() string {
	b := make([]byte, randomBytes)
	_, _ = rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// safeReturn keeps the page to return to after the sign-in on this site.
func safeReturn(path string) string {
	if !strings.HasPrefix(path, "/") || strings.HasPrefix(path, "//") || strings.HasPrefix(path, "/\\") {
		return "/"
	}
	return path
}
