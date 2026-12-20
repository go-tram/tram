// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/spf13/pflag"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
	"github.com/go-tram/tram/internal/adapters/sink"
	"github.com/go-tram/tram/internal/adapters/source"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/catalog"
	"github.com/go-tram/tram/internal/core"
	"github.com/go-tram/tram/internal/core/domain"
)

// uiFlags are the flags of the dispatcher's web UI.
type uiFlags struct {
	address string
	auth    string
}

func addUIFlags(flags *pflag.FlagSet, f *uiFlags) {
	flags.StringVar(&f.address, "ui-address", "",
		"Address of the web UI, e.g. :8443 (default off)")
	flags.StringVar(&f.auth, "ui-auth", string(k8scrd.UIAuthProxy),
		"Authentication of the web UI: proxy trusts the oauth2-proxy in front and impersonates the user its "+
			"headers name; none uses the dispatcher's own credentials. Both need a loopback --ui-address")
}

// options returns the UI's options, nil if the UI is off.
func (f *uiFlags) options(logger *slog.Logger) (*k8scrd.UIOptions, error) {
	if f.address == "" {
		return nil, nil //nolint:nilnil // No UI is no error.
	}
	opts := &k8scrd.UIOptions{
		Address: f.address,
		Auth:    k8scrd.UIAuthMode(f.auth),
		Checks:  uiChecks(logger),
	}
	return opts, opts.Validate()
}

// uiChecks are the checks of tram validate, tram test and tram components for
// the UI.
func uiChecks(logger *slog.Logger) k8scrd.UIChecks {
	quiet := slog.New(slog.DiscardHandler)
	stages := stage.NewFactory(quiet)
	list := components()
	// The examples and the reference are embedded and tested, so an error is
	// a bug of the build: the builder then starts components without a spec,
	// and the editors know no fields.
	examples, examplesErr := uiExamples()
	if examplesErr != nil {
		logger.Error("No examples for the line builder", slog.Any("error", examplesErr))
	}
	refs, refsErr := catalog.References()
	if refsErr != nil {
		logger.Error("No component reference for the UI", slog.Any("error", refsErr))
	}
	byKey := make(map[string]catalog.Reference, len(refs))
	for _, r := range refs {
		byKey[r.Kind+"/"+r.Type] = r
	}
	entries := make([]k8scrd.UIComponent, 0, len(list))
	for _, c := range list {
		example := examples[c.Kind][c.Type]
		ref := byKey[string(c.Kind)+"/"+c.Type]
		entries = append(entries, k8scrd.UIComponent{
			Kind: string(c.Kind), Type: c.Type, Drivers: c.Drivers, Description: c.Description,
			Example: example.Spec, DriverOptions: example.Drivers,
			Fields: fieldDocs(ref.Fields), DriverFields: driverFieldDocs(ref.DriverFields), Schema: ref.Schema,
			MetricGroups: metricGroupDocs(catalog.MetricGroups(c.Kind, c.Type)),
		})
	}
	return k8scrd.UIChecks{
		Validate: func(spec domain.LineSpec) error {
			// Buffers open their queues in the data directory, so every check
			// gets one of its own.
			dataDir, err := os.MkdirTemp("", "tram-validate-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(dataDir)
			checks := core.Checks{
				Source: source.NewFactory(quiet, source.WithDataDir(dataDir)).Check,
				Sink:   sink.NewFactory(quiet, sink.WithDataDir(dataDir)).Check,
			}
			return core.ValidateLine(spec, checks, stages)
		},
		Test: func(ctx context.Context, spec domain.LineSpec) ([]k8scrd.UITestResult, error) {
			results, err := core.RunLineTests(ctx, spec, stage.NewFactory(logger), logger)
			if err != nil {
				return nil, err
			}
			out := make([]k8scrd.UITestResult, 0, len(results))
			for _, r := range results {
				out = append(out, k8scrd.UITestResult{Name: r.Name, Passed: r.Passed, Problems: r.Problems})
			}
			return out, nil
		},
		LineFile:   func(spec domain.LineSpec) any { return lineFile(spec) },
		Components: entries,
	}
}

func fieldDocs(fields []catalog.Field) []k8scrd.UIFieldDoc {
	out := make([]k8scrd.UIFieldDoc, 0, len(fields))
	for _, f := range fields {
		out = append(out, k8scrd.UIFieldDoc(f))
	}
	return out
}

func metricGroupDocs(groups []catalog.MetricGroup) []k8scrd.UIMetricGroupDoc {
	out := make([]k8scrd.UIMetricGroupDoc, 0, len(groups))
	for _, g := range groups {
		out = append(out, k8scrd.UIMetricGroupDoc(g))
	}
	return out
}

func driverFieldDocs(drivers map[string][]catalog.Field) map[string][]k8scrd.UIFieldDoc {
	out := make(map[string][]k8scrd.UIFieldDoc, len(drivers))
	for name, fields := range drivers {
		out[name] = fieldDocs(fields)
	}
	return out
}
