// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sqlite

import (
	"bytes"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// expire removes the expired entries in several steps, keeps the excluded and
// the newer ones, counts what it removed and gives the pages back.
func TestExpireInSteps(t *testing.T) {
	t.Parallel()
	s, err := openStore(filepath.Join(t.TempDir(), "q.db"))
	require.NoError(t, err)
	defer func() { require.NoError(t, s.close()) }()
	ctx := t.Context()

	const old = 2*expirePage + 10
	cutoff := time.UnixMilli(1_000_000)
	payload := bytes.Repeat([]byte("x"), 4096)
	entries := make([]entry, 0, old+2)
	for i := range old {
		entries = append(entries, entry{
			signal: "logs", payload: payload,
			createdAt: cutoff.Add(-time.Duration(old-i) * time.Millisecond),
		})
	}
	entries = append(entries,
		entry{signal: "logs", payload: payload, createdAt: cutoff},
		entry{signal: "logs", payload: payload, createdAt: cutoff.Add(time.Second)})
	require.NoError(t, s.append(ctx, entries))

	// IDs start at 1; the first and one in the second step are being delivered.
	n, size, err := s.expire(ctx, cutoff, []int64{1, expirePage + 5})
	require.NoError(t, err)
	assert.Equal(t, old-2, n)
	assert.Equal(t, int64(old-2)*int64(len(payload)), size)

	st, err := s.stats(ctx)
	require.NoError(t, err)
	assert.Equal(t, 4, st.entries)
	free, err := s.freePages(ctx)
	require.NoError(t, err)
	assert.Zero(t, free, "free pages left after vacuum")

	// Nothing left to expire.
	n, size, err = s.expire(ctx, cutoff, []int64{1, expirePage + 5})
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Zero(t, size)
}
