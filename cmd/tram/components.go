// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"

	"github.com/go-tram/tram/internal/catalog"
	"github.com/go-tram/tram/internal/core/domain"
)

// component is an entry of tram components.
type component struct {
	Kind        domain.NodeKind `json:"kind"`
	Type        string          `json:"type"`
	Drivers     []string        `json:"drivers,omitempty"`
	Description string          `json:"description"`
}

// components lists every component, in the order of COMPONENTS.md, from
// the catalog.
func components() []component {
	list := catalog.Components()
	out := make([]component, 0, len(list))
	for _, c := range list {
		out = append(out, component{Kind: c.Kind, Type: c.Type, Drivers: c.Drivers(), Description: c.Description})
	}
	return out
}

func newComponentsCmd() *cobra.Command {
	var output string
	kinds := map[string]domain.NodeKind{
		"sources": domain.KindSource, "stages": domain.KindStage, "sinks": domain.KindSink,
	}
	cmd := &cobra.Command{
		Use:   "components [sources|stages|sinks]",
		Short: "List the sources, stages and sinks and their drivers",
		Long: `List the sources, stages and sinks this binary supports, with the drivers
of those that have them. COMPONENTS.md documents their specs.`,
		Args:      cobra.MatchAll(cobra.MaximumNArgs(1), cobra.OnlyValidArgs),
		ValidArgs: []string{"sources", "stages", "sinks"},
		RunE: func(cmd *cobra.Command, args []string) error {
			selected := components()
			if len(args) == 1 {
				selected = nil
				for _, c := range components() {
					if c.Kind == kinds[args[0]] {
						selected = append(selected, c)
					}
				}
			}
			switch output {
			case outputText:
				return writeComponents(cmd.OutOrStdout(), selected)
			case outputJSON:
				encoder := json.NewEncoder(cmd.OutOrStdout())
				encoder.SetIndent("", "  ")
				return encoder.Encode(selected)
			default:
				return fmt.Errorf("invalid --output %q: use %s or %s", output, outputText, outputJSON)
			}
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", outputText, "Output: text or json")
	return cmd
}

func writeComponents(out io.Writer, list []component) error {
	w := tabwriter.NewWriter(out, 0, 0, tablePadding, ' ', 0)
	_, _ = fmt.Fprintln(w, "KIND\tTYPE\tDRIVERS\tDESCRIPTION")
	for _, c := range list {
		drivers := strings.Join(c.Drivers, ", ")
		if drivers == "" {
			drivers = "-"
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%s\n", c.Kind, c.Type, drivers, c.Description)
	}
	return w.Flush()
}
