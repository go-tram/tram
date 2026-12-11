// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
	"github.com/go-tram/tram/internal/adapters/k8scrd/internal/controller"
	"github.com/go-tram/tram/internal/core/domain"
)

// checkRequest is the body of the checks: a Line resource as edited, and
// for tests, the test cases.
type checkRequest struct {
	Line  map[string]any    `json:"line"`
	Tests []domain.LineTest `json:"tests,omitempty"`
}

// problem is a finding of a check; Source tells who found it: tram for the
// checks of the components, kubernetes for the API server's.
type problem struct {
	Source  string `json:"source"`
	Message string `json:"message"`
}

const (
	sourceTram       = "tram"
	sourceKubernetes = "kubernetes"
)

// maxBody bounds the resources the checks accept; the API server allows 3 MiB.
const maxBody = 3 << 20

func readCheck(r *http.Request) (checkRequest, error) {
	var req checkRequest
	data, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		return req, err
	}
	if err = json.Unmarshal(data, &req); err != nil {
		return req, fmt.Errorf("invalid request: %w", err)
	}
	if req.Line == nil {
		return req, errors.New("the request has no line")
	}
	return req, nil
}

// decodeLine decodes a Line resource strictly: an unknown field is an
// error, as the API server with strict field validation reports it.
func decodeLine(object map[string]any) (tramv1.Line, error) {
	var line tramv1.Line
	data, err := json.Marshal(object)
	if err != nil {
		return line, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&line); err != nil {
		return line, fmt.Errorf("the Line resource is invalid: %w", err)
	}
	if line.Namespace == "" || line.Name == "" {
		return line, errors.New("the Line resource needs metadata.name and metadata.namespace")
	}
	return line, nil
}

// domainSpec translates the resource into the core's spec and resolves its
// references as its user: a user who may not read a secret cannot check a
// line with it either.
func domainSpec(r *http.Request, c *kubeClients, line tramv1.Line) (domain.LineSpec, error) {
	name := controller.LineName(types.NamespacedName{Namespace: line.Namespace, Name: line.Name})
	spec, err := controller.ToDomain(name, line)
	if err != nil {
		return domain.LineSpec{}, err
	}
	resolved, err := controller.ResolveRefs(r.Context(), c.client, line.Namespace, *spec)
	if err != nil {
		return domain.LineSpec{}, fmt.Errorf("resolve references: %s", errorMessage(err))
	}
	return resolved, nil
}

// validate checks a Line like tram validate does, and lets the API server
// check it in a dry run.
func (s *Server) validate(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	req, err := readCheck(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	problems := []problem{}
	line, err := decodeLine(req.Line)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"valid": false, "problems": append(problems, problem{sourceTram, err.Error()}),
		})
		return
	}

	if resolved, specErr := domainSpec(r, c, line); specErr != nil {
		problems = append(problems, problem{sourceTram, specErr.Error()})
	} else if s.opts.Checks.Validate != nil {
		if err = s.opts.Checks.Validate(resolved); err != nil {
			problems = append(problems, problem{sourceTram, err.Error()})
		}
	}

	obj := &unstructured.Unstructured{Object: req.Line}
	delete(obj.Object, "status")
	obj.SetManagedFields(nil)
	client := c.dynamic.Resource(lines.gvr).Namespace(line.Namespace)
	dry := []string{metav1.DryRunAll}
	if obj.GetResourceVersion() == "" {
		_, err = client.Create(r.Context(), obj, metav1.CreateOptions{
			DryRun: dry, FieldValidation: metav1.FieldValidationStrict,
		})
	} else {
		_, err = client.Update(r.Context(), obj, metav1.UpdateOptions{
			DryRun: dry, FieldValidation: metav1.FieldValidationStrict,
		})
	}
	if err != nil {
		problems = append(problems, problem{sourceKubernetes, errorMessage(err)})
	}
	writeJSON(w, http.StatusOK, map[string]any{"valid": len(problems) == 0, "problems": problems})
}

// test runs test cases against a Line like tram test does: the stages are
// real, the source and sinks are replaced, nothing outside is contacted.
func (s *Server) test(w http.ResponseWriter, r *http.Request) {
	c := s.clients(w, r)
	if c == nil {
		return
	}
	req, err := readCheck(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if len(req.Tests) == 0 {
		writeError(w, http.StatusBadRequest, errors.New("no test cases"))
		return
	}
	if s.opts.Checks.Test == nil {
		writeError(w, http.StatusNotImplemented, errors.New("this dispatcher cannot run tests"))
		return
	}
	line, err := decodeLine(req.Line)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	resolved, err := domainSpec(r, c, line)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	resolved.Tests = req.Tests
	results, err := s.opts.Checks.Test(r.Context(), resolved)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"results": results})
}

// lineFile turns a Line resource into the line file of its core
// line, with its references unresolved.
func (s *Server) lineFile(w http.ResponseWriter, r *http.Request) {
	req, err := readCheck(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	line, err := decodeLine(req.Line)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	name := controller.LineName(types.NamespacedName{Namespace: line.Namespace, Name: line.Name})
	spec, err := controller.ToDomain(name, line)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	spec.Tests = req.Tests
	if s.opts.Checks.LineFile == nil {
		writeJSON(w, http.StatusOK, spec)
		return
	}
	writeJSON(w, http.StatusOK, s.opts.Checks.LineFile(*spec))
}
