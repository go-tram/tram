// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"time"
)

const (
	sessionCookie = "tram_session"
	loginCookie   = "tram_login"
	// maxCookieSize stays below the 4 KiB browsers keep per cookie.
	maxCookieSize = 4000
	loginTTL      = 10 * time.Minute
	// keySize is the size of an AES-256 key.
	keySize = 32
)

var (
	errNoSession       = errors.New("not signed in")
	errSessionTooLarge = errors.New("the session does not fit into a cookie: too many groups; " +
		"limit the groups claim of the OIDC provider")
)

// identity is who a request acts as. Impersonate is false only without
// sign-in, where the manager's credentials are used.
type identity struct {
	User        string   `json:"u"`
	Groups      []string `json:"g,omitempty"`
	Expires     int64    `json:"e"`
	Impersonate bool     `json:"-"`
}

// loginState is kept in a cookie between the redirect to the provider and
// the callback.
type loginState struct {
	State    string `json:"s"`
	Nonce    string `json:"n"`
	Verifier string `json:"v"`
	ReturnTo string `json:"r"`
	Expires  int64  `json:"e"`
}

// cookies encrypts and authenticates the values of cookies with AES-GCM.
type cookies struct {
	aead   cipher.AEAD
	secure bool
}

// newCookies derives the key from secret; an empty secret gets a random key.
func newCookies(secret []byte, secure bool) (*cookies, error) {
	if len(secret) == 0 {
		secret = make([]byte, keySize)
		if _, err := rand.Read(secret); err != nil {
			return nil, err
		}
	}
	key := sha256.Sum256(secret)
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &cookies{aead: aead, secure: secure}, nil
}

// set writes value as the cookie name until expires. The name is part of the
// authenticated data, so a value cannot be moved to another cookie.
func (c *cookies) set(w http.ResponseWriter, name string, value any, expires time.Time) error {
	plain, err := json.Marshal(value)
	if err != nil {
		return err
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err = rand.Read(nonce); err != nil {
		return err
	}
	sealed := c.aead.Seal(nonce, nonce, plain, []byte(name))
	encoded := base64.RawURLEncoding.EncodeToString(sealed)
	if len(encoded) > maxCookieSize {
		return errSessionTooLarge
	}
	// Secure is set when the UI is served over HTTPS, see New.
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // HttpOnly and SameSite are set; Secure follows the scheme.
		Name:     name,
		Value:    encoded,
		Path:     "/",
		Expires:  expires,
		HttpOnly: true,
		Secure:   c.secure,
		SameSite: http.SameSiteLaxMode,
	})
	return nil
}

// get reads the cookie name into value.
func (c *cookies) get(r *http.Request, name string, value any) error {
	cookie, err := r.Cookie(name)
	if err != nil {
		return errNoSession
	}
	sealed, err := base64.RawURLEncoding.DecodeString(cookie.Value)
	if err != nil || len(sealed) < c.aead.NonceSize() {
		return errNoSession
	}
	nonce, ciphertext := sealed[:c.aead.NonceSize()], sealed[c.aead.NonceSize():]
	plain, err := c.aead.Open(nil, nonce, ciphertext, []byte(name))
	if err != nil {
		return errNoSession
	}
	if err = json.Unmarshal(plain, value); err != nil {
		return errNoSession
	}
	return nil
}

func (c *cookies) clear(w http.ResponseWriter, name string) {
	http.SetCookie(w, &http.Cookie{ //nolint:gosec // As set by set.
		Name: name, Value: "", Path: "/", MaxAge: -1,
		HttpOnly: true, Secure: c.secure, SameSite: http.SameSiteLaxMode,
	})
}
