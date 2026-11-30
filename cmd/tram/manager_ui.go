// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/spf13/pflag"

	tram "github.com/go-tram/tram"
	"github.com/go-tram/tram/internal/adapters/k8scrd"
	"github.com/go-tram/tram/internal/adapters/sink"
	"github.com/go-tram/tram/internal/adapters/source"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/componentdoc"
	"github.com/go-tram/tram/internal/core"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	uiClientSecretEnv = "TRAM_UI_OIDC_CLIENT_SECRET" //nolint:gosec // The name of a variable, not a secret.
	uiSessionKeyEnv   = "TRAM_UI_SESSION_KEY"
	uiSessionTTL      = 8 * time.Hour
)

// uiFlags are the flags of the manager's web UI.
type uiFlags struct {
	address          string
	auth             string
	oidc             k8scrd.UIOIDCOptions
	clientSecretFile string
	sessionKeyFile   string
	sessionTTL       time.Duration
}

func addUIFlags(flags *pflag.FlagSet, f *uiFlags) {
	flags.StringVar(&f.address, "ui-address", "",
		"Address of the web UI, e.g. :8443 (default off)")
	flags.StringVar(&f.auth, "ui-auth", string(k8scrd.UIAuthOIDC),
		"Sign-in of the web UI: oidc impersonates the signed-in user; none uses the manager's own "+
			"credentials and needs a loopback --ui-address")
	flags.StringVar(&f.oidc.IssuerURL, "ui-oidc-issuer-url", "", "Issuer URL of the OIDC provider")
	flags.StringVar(&f.oidc.ClientID, "ui-oidc-client-id", "", "OIDC client ID of the web UI")
	flags.StringVar(&f.clientSecretFile, "ui-oidc-client-secret-file", "",
		"File with the OIDC client secret (or env "+uiClientSecretEnv+")")
	flags.StringVar(&f.oidc.RedirectURL, "ui-oidc-redirect-url", "",
		"Callback URL of the web UI as the provider knows it, e.g. https://tram.example.com/auth/callback")
	flags.StringSliceVar(&f.oidc.Scopes, "ui-oidc-scopes", nil,
		"OIDC scopes (default openid,email,profile,groups)")
	flags.StringVar(&f.oidc.UsernameClaim, "ui-oidc-username-claim", "email",
		"Claim of the ID token that names the impersonated user")
	flags.StringVar(&f.oidc.GroupsClaim, "ui-oidc-groups-claim", "groups",
		"Claim of the ID token that lists the impersonated groups")
	flags.StringVar(&f.oidc.UsernamePrefix, "ui-oidc-username-prefix", "",
		"Prefix of impersonated user names; match the API server's --oidc-username-prefix")
	flags.StringVar(&f.oidc.GroupsPrefix, "ui-oidc-groups-prefix", "",
		"Prefix of impersonated groups; match the API server's --oidc-groups-prefix")
	flags.StringVar(&f.sessionKeyFile, "ui-session-key-file", "",
		"File with the secret that encrypts session cookies, the same for all replicas (or env "+
			uiSessionKeyEnv+"; default a random key per process)")
	flags.DurationVar(&f.sessionTTL, "ui-session-ttl", uiSessionTTL, "How long a sign-in to the web UI lasts")
}

// options returns the UI's options, nil if the UI is off.
func (f *uiFlags) options(namespaces []string, logger *slog.Logger) (*k8scrd.UIOptions, error) {
	if f.address == "" {
		return nil, nil //nolint:nilnil // No UI is no error.
	}
	opts := &k8scrd.UIOptions{
		Address:    f.address,
		Auth:       k8scrd.UIAuthMode(f.auth),
		OIDC:       f.oidc,
		SessionTTL: f.sessionTTL,
		Namespaces: namespaces,
		Checks:     uiChecks(logger),
	}
	secret, err := secretFrom(f.clientSecretFile, uiClientSecretEnv)
	if err != nil {
		return nil, err
	}
	opts.OIDC.ClientSecret = string(secret)
	if opts.SessionKey, err = secretFrom(f.sessionKeyFile, uiSessionKeyEnv); err != nil {
		return nil, err
	}
	return opts, opts.Validate()
}

// secretFrom reads a secret from a file, or else from an environment
// variable.
func secretFrom(file, env string) ([]byte, error) {
	if file == "" {
		return []byte(os.Getenv(env)), nil
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("read secret: %w", err)
	}
	return []byte(strings.TrimSpace(string(data))), nil
}

// uiChecks are the checks of tram validate, tram test and tram components for
// the UI.
func uiChecks(logger *slog.Logger) k8scrd.UIChecks {
	quiet := slog.New(slog.DiscardHandler)
	stages := stage.NewFactory(quiet)
	list := components()
	// The examples are embedded and tested, so an error is a bug of the
	// build: the builder then starts components without a spec.
	docs := componentdoc.Parse(tram.ComponentsMarkdown)
	examples, examplesErr := uiExamples()
	if examplesErr != nil {
		logger.Error("No examples for the stream builder", slog.Any("error", examplesErr))
	}
	catalog := make([]k8scrd.UIComponent, 0, len(list))
	for _, c := range list {
		example := examples[c.Kind][c.Type]
		doc := docs[string(c.Kind)][c.Type]
		catalog = append(catalog, k8scrd.UIComponent{
			Kind: string(c.Kind), Type: c.Type, Drivers: c.Drivers, Description: c.Description,
			Example: example.Spec, DriverOptions: example.Drivers,
			Fields: fieldDocs(doc.Fields), DriverFields: driverFieldDocs(doc.Drivers),
		})
	}
	return k8scrd.UIChecks{
		Validate: func(spec domain.StreamSpec) error {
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
			return core.ValidateStream(spec, checks, stages)
		},
		Test: func(ctx context.Context, spec domain.StreamSpec) ([]k8scrd.UITestResult, error) {
			results, err := core.RunStreamTests(ctx, spec, stage.NewFactory(logger), logger)
			if err != nil {
				return nil, err
			}
			out := make([]k8scrd.UITestResult, 0, len(results))
			for _, r := range results {
				out = append(out, k8scrd.UITestResult{Name: r.Name, Passed: r.Passed, Problems: r.Problems})
			}
			return out, nil
		},
		StreamFile: func(spec domain.StreamSpec) any { return streamFile(spec) },
		Components: catalog,
	}
}

func fieldDocs(fields []componentdoc.Field) []k8scrd.UIFieldDoc {
	out := make([]k8scrd.UIFieldDoc, 0, len(fields))
	for _, f := range fields {
		out = append(out, k8scrd.UIFieldDoc(f))
	}
	return out
}

func driverFieldDocs(drivers map[string][]componentdoc.Field) map[string][]k8scrd.UIFieldDoc {
	out := make(map[string][]k8scrd.UIFieldDoc, len(drivers))
	for name, fields := range drivers {
		out[name] = fieldDocs(fields)
	}
	return out
}
