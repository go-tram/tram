// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"encoding/json"
	"errors"
	"net/http"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
)

// resource is a kind of resource the UI reads or changes. The proxy of ADR
// 0021 serves Engines and Streams; the checks read Streams.
type resource struct {
	gvr schema.GroupVersionResource
}

//nolint:gochecknoglobals // The fixed description of the kind the checks read.
var streams = resource{gvr: tramv1.GroupVersion.WithResource("streams")}

// kubeFactory makes the clients of a request: they impersonate its user.
type kubeFactory struct {
	base   *rest.Config
	scheme *runtime.Scheme
	mapper meta.RESTMapper
}

// kubeClients are the clients of one request.
type kubeClients struct {
	config    *rest.Config
	dynamic   dynamic.Interface
	clientset kubernetes.Interface
	client    client.Client
}

func (f *kubeFactory) forIdentity(id identity) (*kubeClients, error) {
	config := rest.CopyConfig(f.base)
	if id.Impersonate {
		config.Impersonate = rest.ImpersonationConfig{UserName: id.User, Groups: id.Groups}
	}
	httpClient, err := rest.HTTPClientFor(config)
	if err != nil {
		return nil, err
	}
	c := &kubeClients{config: config}
	if c.dynamic, err = dynamic.NewForConfigAndClient(config, httpClient); err != nil {
		return nil, err
	}
	if c.clientset, err = kubernetes.NewForConfigAndClient(config, httpClient); err != nil {
		return nil, err
	}
	if c.client, err = client.New(config, client.Options{
		HTTPClient: httpClient, Scheme: f.scheme, Mapper: f.mapper,
	}); err != nil {
		return nil, err
	}
	return c, nil
}

// clients returns the clients of r's user, or answers the request with an
// error and returns nil.
func (s *Server) clients(w http.ResponseWriter, r *http.Request) *kubeClients {
	c, err := s.kube.forIdentity(identityFrom(r.Context()))
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return nil
	}
	return c
}

type apiError struct {
	Error  string `json:"error"`
	Reason string `json:"reason,omitempty"`
	// Causes are the fields an invalid resource failed on.
	Causes []string `json:"causes,omitempty"`
}

func writeJSON(w http.ResponseWriter, code int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, apiError{Error: err.Error()})
}

// errorMessage is an error of the Kubernetes API as the UI shows it.
func errorMessage(err error) string {
	var status apierrors.APIStatus
	if errors.As(err, &status) {
		return status.Status().Message
	}
	return err.Error()
}

// writeKubeError answers with the status of an error of the Kubernetes API,
// so the UI can tell forbidden, missing and conflicting resources apart.
func writeKubeError(w http.ResponseWriter, err error) {
	var status apierrors.APIStatus
	if !errors.As(err, &status) {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	s := status.Status()
	body := apiError{Error: s.Message, Reason: string(s.Reason)}
	if s.Details != nil {
		for _, cause := range s.Details.Causes {
			body.Causes = append(body.Causes, cause.Field+": "+cause.Message)
		}
	}
	code := int(s.Code)
	if code == 0 {
		code = http.StatusInternalServerError
	}
	writeJSON(w, code, body)
}
