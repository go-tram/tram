// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/k8scrd"
)

// Not parallel: the dispatcher sets controller-runtime's global logger.
//
//nolint:paralleltest // see above
func TestRunDispatcherRejectsEmptyNamespace(t *testing.T) {
	err := runDispatcher(t.Context(), slog.New(slog.DiscardHandler), dispatcherOptions{
		watchNamespaces: []string{"telemetry", ""},
	})
	require.ErrorIs(t, err, k8scrd.ErrEmptyNamespace)
}

func TestDispatcherFlagDefaults(t *testing.T) {
	t.Parallel()

	cmd := newDispatcherCmd(slog.New(slog.DiscardHandler))
	leaderElect, err := cmd.Flags().GetBool("leader-elect")
	require.NoError(t, err)
	assert.True(t, leaderElect, "replicas of the dispatcher elect a leader by default")
}

func TestRunDispatcherRejectsAnUnknownDepotLogFormat(t *testing.T) {
	t.Parallel()

	err := runDispatcher(t.Context(), slog.New(slog.DiscardHandler), dispatcherOptions{depotLogFormat: "xml"})
	require.ErrorContains(t, err, "invalid --depot-log-format")
}
