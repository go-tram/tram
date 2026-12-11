// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

type ctxKey struct{}

// The headers of the proxy in front, oauth2-proxy, that carry the identity
// of the signed-in user (ADR 0022). The UI's loopback address makes them
// trustworthy: only the proxy can reach it.
const (
	headerUser   = "X-Forwarded-User"
	headerGroups = "X-Forwarded-Groups"
)

var errNoIdentity = errors.New("no signed-in user")

// identityFrom returns the identity the middleware put into ctx.
func identityFrom(ctx context.Context) identity {
	id, _ := ctx.Value(ctxKey{}).(identity)
	return id
}

// identity is who a request acts as. Impersonate is false only without
// sign-in, where the dispatcher's own credentials are used.
type identity struct {
	User        string   `json:"u"`
	Groups      []string `json:"g,omitempty"`
	Impersonate bool     `json:"-"`
}

// identify returns the identity of r: the user and groups the proxy in
// front, oauth2-proxy, sets the headers of; the dispatcher itself with
// --ui-auth=none. No headers is no user: the UI's address decides who may
// set them, so no other check follows.
func (s *Server) identify(r *http.Request) (identity, error) {
	if s.opts.Auth == AuthNone {
		return identity{User: "dispatcher"}, nil
	}
	user := strings.TrimSpace(r.Header.Get(headerUser))
	if user == "" {
		return identity{}, errNoIdentity
	}
	id := identity{User: user, Impersonate: true}
	// oauth2-proxy sends a group per header line or joins them with commas.
	for _, raw := range r.Header.Values(headerGroups) {
		for g := range strings.SplitSeq(raw, ",") {
			if name := strings.TrimSpace(g); name != "" {
				id.Groups = append(id.Groups, name)
			}
		}
	}
	return id, nil
}
