// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Command gen writes the component reference from the Go specs and their
// comments (ADR 0023): internal/catalog/reference.json, which the binary
// embeds, and the field tables of COMPONENTS.md. Its argument is the root of
// the repository; `go generate ./internal/catalog` runs it.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/go-tram/tram/internal/catalog"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gen:", err)
		os.Exit(1)
	}
}

// args is the number of arguments with the program's name.
const args = 2

func run() error {
	if len(os.Args) != args {
		return fmt.Errorf("usage: gen <root of the repository>")
	}
	if err := os.Chdir(os.Args[1]); err != nil {
		return err
	}
	refs, err := catalog.Build()
	if err != nil {
		return err
	}
	data, err := json.MarshalIndent(refs, "", "  ")
	if err != nil {
		return err
	}
	if err = os.WriteFile(
		filepath.Join("internal", "catalog", "reference.json"),
		append(data, '\n'),
		0o600,
	); err != nil {
		return err
	}
	markdown, err := os.ReadFile("COMPONENTS.md")
	if err != nil {
		return err
	}
	updated, err := catalog.UpdateMarkdown(string(markdown), refs)
	if err != nil {
		return err
	}
	return os.WriteFile("COMPONENTS.md", []byte(updated), 0o600) //nolint:gosec // a fixed file of the repository
}
