// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
)

const (
	readHeaderTimeout = 10 * time.Second
	shutdownTimeout   = 5 * time.Second
	defaultSessionTTL = 8 * time.Hour
	// csrfHeader must be sent with every request that changes something. A
	// browser sends it cross-site only after a CORS preflight, which the UI
	// never allows.
	csrfHeader = "X-Tram-Ui"
)

// Server is the UI's HTTP server. It runs on every replica of the manager,
// not only on the leader.
type Server struct {
	opts    Options
	kube    *kubeFactory
	auth    *authenticator
	handler http.Handler
	logger  *slog.Logger
}

// New creates the UI of the cluster of config. scheme and mapper are those
// of the manager.
func New(opts Options, config *rest.Config, scheme *runtime.Scheme, mapper meta.RESTMapper, logger *slog.Logger) (
	*Server, error,
) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if opts.SessionTTL <= 0 {
		opts.SessionTTL = defaultSessionTTL
	}
	if len(opts.SessionKey) == 0 && opts.Auth == AuthOIDC {
		logger.Warn("The UI has no session key: sessions end with the process and differ between replicas; " +
			"set --ui-session-key-file")
	}
	c, err := newCookies(opts.SessionKey, strings.HasPrefix(opts.OIDC.RedirectURL, "https://"))
	if err != nil {
		return nil, err
	}
	s := &Server{
		opts:   opts,
		kube:   &kubeFactory{base: config, scheme: scheme, mapper: mapper},
		auth:   &authenticator{mode: opts.Auth, opts: opts.OIDC, ttl: opts.SessionTTL, cookies: c, logger: logger},
		logger: logger,
	}
	s.handler = s.routes()
	return s, nil
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /auth/login", s.auth.login)
	mux.HandleFunc("GET /auth/callback", s.auth.callback)
	mux.HandleFunc("POST /auth/logout", s.auth.logout)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })

	api := http.NewServeMux()
	api.HandleFunc("GET /api/session", s.session)
	api.HandleFunc("GET /api/components", s.components)

	// The proxy of ADR 0021: reads and writes of Kubernetes resources pass
	// through to the API server as the signed-in user. What passes is what
	// is registered here; the verbs of every entry are checked again by the
	// proxy itself.
	api.HandleFunc("GET /api/namespaces", s.proxy(proxied["namespaces"]))
	api.HandleFunc("GET /api/storageclasses", s.proxy(proxied["storageclasses"]))
	api.HandleFunc("GET /api/engines", s.proxy(proxied["engines"]))
	api.HandleFunc("GET /api/streams", s.proxy(proxied["streams"]))
	for _, res := range []proxiedResource{proxied["engines"], proxied["streams"]} {
		api.HandleFunc("GET /api/namespaces/{ns}/"+res.gvr.Resource, s.proxy(res))
		api.HandleFunc("POST /api/namespaces/{ns}/"+res.gvr.Resource, s.proxy(res))
		api.HandleFunc("GET /api/namespaces/{ns}/"+res.gvr.Resource+"/{name}", s.proxy(res))
		api.HandleFunc("PUT /api/namespaces/{ns}/"+res.gvr.Resource+"/{name}", s.proxy(res))
		api.HandleFunc("PATCH /api/namespaces/{ns}/"+res.gvr.Resource+"/{name}", s.proxy(res))
		api.HandleFunc("DELETE /api/namespaces/{ns}/"+res.gvr.Resource+"/{name}", s.proxy(res))
	}
	// What the detail views read to show what became of a resource.
	for _, res := range []proxiedResource{
		proxied["pods"], proxied["jobs"], proxied["persistentvolumeclaims"], proxied["events"],
	} {
		api.HandleFunc("GET /api/namespaces/{ns}/"+res.gvr.Resource, s.proxy(res))
		api.HandleFunc("GET /api/namespaces/{ns}/"+res.gvr.Resource+"/{name}", s.proxy(res))
	}

	api.HandleFunc("GET /api/namespaces/{ns}/streams/{name}/tap", s.tap)
	api.HandleFunc("GET /api/namespaces/{ns}/streams/{name}/metrics", s.streamMetricsOf)

	api.HandleFunc("POST /api/check/validate", s.validate)
	api.HandleFunc("POST /api/check/test", s.test)
	api.HandleFunc("POST /api/check/streamfile", s.streamFile)

	mux.Handle("/api/", s.authenticated(api))
	mux.Handle("/", staticHandler())
	return securityHeaders(mux)
}

// authenticated puts the identity into the request's context, answers 401
// without one and requires the CSRF header for changes.
func (s *Server) authenticated(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, err := s.auth.identify(r)
		if err != nil {
			writeError(w, http.StatusUnauthorized, err)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead && r.Header.Get(csrfHeader) == "" {
			writeError(w, http.StatusForbidden, errors.New("missing "+csrfHeader+" header"))
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxKey{}, id)))
	})
}

func securityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		// The component library injects its styles at runtime.
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; "+
			"img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("Referrer-Policy", "same-origin")
		next.ServeHTTP(w, r)
	})
}

// ServeHTTP serves the UI, for tests.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.handler.ServeHTTP(w, r) }

// Start serves the UI until ctx ends. It implements manager.Runnable.
func (s *Server) Start(ctx context.Context) error {
	server := &http.Server{
		Addr:              s.opts.Address,
		Handler:           s.handler,
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	errs := make(chan error, 1)
	go func() {
		s.logger.InfoContext(ctx, "Serving the UI", slog.String("address", s.opts.Address),
			slog.String("auth", string(s.opts.Auth)))
		errs <- server.ListenAndServe()
	}()
	select {
	case err := <-errs:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()
		return server.Shutdown(shutdownCtx)
	}
}

// NeedLeaderElection is false: every replica serves the UI.
func (*Server) NeedLeaderElection() bool { return false }

func (s *Server) session(w http.ResponseWriter, r *http.Request) {
	id := identityFrom(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"user":      id.User,
		claimGroups: id.Groups,
		"auth":      s.opts.Auth,
	})
}

func (s *Server) components(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.opts.Checks.Components)
}
