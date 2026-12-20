// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"regexp"
)

var lineNamePattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)

func ValidateLineName(name string) error {
	if !lineNamePattern.MatchString(name) {
		return fmt.Errorf("%w: %q must match %s", ErrInvalidLineName, name, lineNamePattern)
	}
	return nil
}

func ParseSpec[T any](raw map[string]any, spec T) (T, error) {
	if raw == nil {
		return spec, nil
	}

	data, err := json.Marshal(raw)
	if err != nil {
		return spec, fmt.Errorf("failed to marshal spec: %w", err)
	}

	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err = decoder.Decode(&spec); err != nil {
		return spec, fmt.Errorf("failed to unmarshal spec: %w", err)
	}

	return spec, nil
}

type SourceSpec struct {
	Name    string
	Type    string
	Spec    map[string]any
	Metrics ComponentMetrics
}
type StageSpec struct {
	Name    string
	Type    string
	From    string
	Spec    map[string]any
	Metrics ComponentMetrics
}
type SinkSpec struct {
	Name    string
	Type    string
	From    string
	Spec    map[string]any
	Metrics ComponentMetrics
}
type LineSpec struct {
	Name    string
	Source  SourceSpec
	Stages  []StageSpec
	Sinks   []SinkSpec
	Metrics MetricsSpec
	// Suspended keeps the line defined but does not run its source: no
	// ports are opened and no consumers are attached. Stages and sinks are
	// built and wired, so unsuspending starts the source alone.
	Suspended bool `json:"suspended,omitempty"`
	// Tests are test cases of the line. They are never run by loading the
	// line; only an explicit test run executes them.
	Tests []LineTest `json:"tests,omitempty"`
}

func (s SourceSpec) Equal(o SourceSpec) bool {
	return s.Name == o.Name && s.Type == o.Type && componentSpecsEqual(s.Spec, o.Spec) &&
		maps.Equal(s.Metrics, o.Metrics)
}

func (s StageSpec) Equal(o StageSpec) bool {
	return s.Name == o.Name && s.Type == o.Type && s.From == o.From && componentSpecsEqual(s.Spec, o.Spec) &&
		maps.Equal(s.Metrics, o.Metrics)
}

func (s SinkSpec) Equal(o SinkSpec) bool {
	return s.Name == o.Name && s.Type == o.Type && s.From == o.From && componentSpecsEqual(s.Spec, o.Spec) &&
		maps.Equal(s.Metrics, o.Metrics)
}

func (s LineSpec) Equal(o LineSpec) bool {
	return s.Name == o.Name &&
		s.Source.Equal(o.Source) &&
		equalByName(s.Stages, o.Stages, func(stage StageSpec) string { return stage.Name }, StageSpec.Equal) &&
		equalByName(s.Sinks, o.Sinks, func(sink SinkSpec) string { return sink.Name }, SinkSpec.Equal) &&
		s.Metrics.Equal(o.Metrics) &&
		s.Suspended == o.Suspended
}

func equalByName[T any](a, b []T, name func(T) string, equal func(T, T) bool) bool {
	if len(a) != len(b) {
		return false
	}
	byName := make(map[string]T, len(b))
	for _, element := range b {
		byName[name(element)] = element
	}
	for _, element := range a {
		other, ok := byName[name(element)]
		if !ok || !equal(element, other) {
			return false
		}
		delete(byName, name(element))
	}
	return true
}

func componentSpecsEqual(a, b map[string]any) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	encodedA, errA := json.Marshal(a)
	encodedB, errB := json.Marshal(b)
	if errA != nil || errB != nil {
		return reflect.DeepEqual(a, b)
	}
	return bytes.Equal(encodedA, encodedB)
}

type LineSpecWatchEventType string

const (
	LineSpecWatchEventTypeUpsert LineSpecWatchEventType = "update"
	LineSpecWatchEventTypeDelete LineSpecWatchEventType = "delete"
)

type LineSpecWatchEvent struct {
	LineSpec  LineSpec
	EventType LineSpecWatchEventType
}
