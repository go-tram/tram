// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/core/domain"
)

func TestReject(t *testing.T) {
	t.Parallel()

	reason := errors.New("broken")
	err := domain.Reject(reason)
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorIs(t, err, reason)
	assert.EqualError(t, err, "event rejected: broken")
}

func TestRejectf(t *testing.T) {
	t.Parallel()

	reason := errors.New("broken")
	err := domain.Rejectf("upload %s object: %w", "logs", reason)
	require.ErrorIs(t, err, domain.ErrEventRejected)
	require.ErrorIs(t, err, reason)
	assert.EqualError(t, err, "event rejected: upload logs object: broken")
}
