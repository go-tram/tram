// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package testrun

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/go-tram/tram/internal/adapters/configsync"
	"github.com/go-tram/tram/internal/core/domain"
)

// lineFile is a line as file sync reads it, plus its test cases, which
// file sync ignores.
type lineFile struct {
	configsync.LineSpec

	Tests []domain.LineTest `json:"tests,omitempty"`
}

// LoadLine reads a line file: either a bare line object or a file sync
// file that wraps it in {"line": {...}}. The line is read with the same
// field names as file sync, so a file runs the same in both.
func LoadLine(path string) (domain.LineSpec, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return domain.LineSpec{}, err
	}
	var wrapper struct {
		Line json.RawMessage `json:"line"`
	}
	if err = json.Unmarshal(data, &wrapper); err != nil {
		return domain.LineSpec{}, fmt.Errorf("invalid line file %s: %w", path, err)
	}
	if len(wrapper.Line) > 0 {
		data = wrapper.Line
	}
	var file lineFile
	if err = json.Unmarshal(data, &file); err != nil {
		return domain.LineSpec{}, fmt.Errorf("invalid line file %s: %w", path, err)
	}
	spec := (&configsync.Line{Line: file.LineSpec}).AsDomain()
	spec.Tests = file.Tests
	return *spec, nil
}
