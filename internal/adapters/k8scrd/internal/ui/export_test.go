// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"net/http"
	"net/http/httptest"
	"time"
)

// SessionCookie returns a session cookie for user and groups, as a sign-in
// with key would set it.
func SessionCookie(key []byte, user string, groups ...string) (*http.Cookie, error) {
	c, err := newCookies(key, false)
	if err != nil {
		return nil, err
	}
	rec := httptest.NewRecorder()
	id := identity{User: user, Groups: groups, Expires: time.Now().Add(time.Hour).Unix()}
	if err = c.set(rec, sessionCookie, id, time.Now().Add(time.Hour)); err != nil {
		return nil, err
	}
	return rec.Result().Cookies()[0], nil
}

// IdentityOf maps the claims of an ID token as a sign-in with opts does.
func IdentityOf(opts OIDCOptions, claims map[string]any) (string, []string, error) {
	a := &authenticator{opts: opts, ttl: time.Hour}
	id, err := a.identityOf(claims)
	return id.User, id.Groups, err
}

func SafeReturn(path string) string { return safeReturn(path) }

const CSRFHeader = csrfHeader
