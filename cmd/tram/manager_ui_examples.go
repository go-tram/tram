// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	_ "embed"
	"encoding/json"
	"fmt"

	"github.com/go-tram/tram/internal/core/domain"
)

// uiExamplesJSON holds, by kind and type, the starting point the stream
// builder of the UI gives a component: a spec that is valid once the
// secrets it refers to exist, and for each driver the options the builder
// puts under the driver's name when the user picks it. Secrets are
// references to a Secret in the namespace of the Stream, so they stay out
// of the resource. TestUIExamplesAreValid checks every example with each of
// its drivers.
//
//go:embed ui_examples.json
var uiExamplesJSON []byte

type uiExample struct {
	Spec    map[string]any            `json:"spec,omitempty"`
	Drivers map[string]map[string]any `json:"drivers,omitempty"`
}

// uiExamples returns the examples of the stream builder, by kind and type.
func uiExamples() (map[domain.NodeKind]map[string]uiExample, error) {
	var examples map[domain.NodeKind]map[string]uiExample
	if err := json.Unmarshal(uiExamplesJSON, &examples); err != nil {
		return nil, fmt.Errorf("the examples of the stream builder: %w", err)
	}
	return examples, nil
}
