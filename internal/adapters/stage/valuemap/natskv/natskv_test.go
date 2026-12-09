// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package natskv_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/stage/valuemap/natskv"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/testutil/natstest"
)

const bucket = "links"

func TestOpenValidates(t *testing.T) {
	t.Parallel()

	d := natskv.New(validator.New())
	logger := slog.New(slog.DiscardHandler)
	for name, c := range map[string]struct {
		opts map[string]any
		err  error
	}{
		"missing url":     {opts: map[string]any{"bucket": bucket}},
		"missing bucket":  {opts: map[string]any{"url": "nats://localhost:4222"}},
		"invalid resync":  {opts: map[string]any{"url": "nats://x", "bucket": bucket, "resync": "often"}, err: natskv.ErrInvalidResync},
		"negative resync": {opts: map[string]any{"url": "nats://x", "bucket": bucket, "resync": "-1s"}, err: natskv.ErrInvalidResync},
		"wildcard prefix": {opts: map[string]any{"url": "nats://x", "bucket": bucket, "prefix": "links.*"}, err: natskv.ErrInvalidPrefix},
		"trailing dot":    {opts: map[string]any{"url": "nats://x", "bucket": bucket, "prefix": "links."}, err: natskv.ErrInvalidPrefix},
		"unknown field":   {opts: map[string]any{"url": "nats://x", "bucket": bucket, "table": map[string]any{}}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := d.Open(c.opts, logger)
			require.Error(t, err)
			if c.err != nil {
				require.ErrorIs(t, err, c.err)
			}
		})
	}

	tbl, err := d.Open(map[string]any{"url": "nats://127.0.0.1:1", "bucket": bucket}, logger)
	require.NoError(t, err, "Open does not connect")
	require.NoError(t, tbl.Close(), "a table that never started closes")
}

func setup(t *testing.T) (string, jetstream.KeyValue) {
	t.Helper()
	url := natstest.Start(t)
	nc, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	kv, err := js.CreateKeyValue(t.Context(), jetstream.KeyValueConfig{Bucket: bucket})
	require.NoError(t, err)
	return url, kv
}

func open(t *testing.T, opts map[string]any) table.Table {
	t.Helper()
	tbl, err := natskv.New(validator.New()).Open(opts, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, tbl.Close()) })
	tbl.Start()
	select {
	case <-tbl.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("the table did not become ready")
	}
	return tbl
}

func lookup(tbl table.Table, key string) []string {
	values, _ := tbl.Lookup(key)
	return values
}

func TestTableFollowsTheBucket(t *testing.T) {
	t.Parallel()

	url, kv := setup(t)
	ctx := t.Context()
	for _, key := range []string{
		"tenant.t1.r1", "tenant.t1.r2", "tenant.t2.r1", "tenant.t3.host.example.com",
		"other.t1.r9", // another prefix
		"tenant.t4",   // no target
	} {
		_, err := kv.PutString(ctx, key, "")
		require.NoError(t, err)
	}
	_, err := kv.PutString(ctx, "tenant.t5.gone", "")
	require.NoError(t, err)
	require.NoError(t, kv.Delete(ctx, "tenant.t5.gone"))

	tbl := open(t, map[string]any{"url": url, "bucket": bucket, "prefix": "tenant"})

	assert.Equal(t, []string{"r1", "r2"}, lookup(tbl, "t1"))
	assert.Equal(t, []string{"r1"}, lookup(tbl, "t2"))
	assert.Equal(t, []string{"host.example.com"}, lookup(tbl, "t3"), "a target value may contain dots")
	assert.Nil(t, lookup(tbl, "t4"), "a key without target is skipped")
	assert.Nil(t, lookup(tbl, "t5"), "a deleted key is not loaded")
	stats := tbl.Stats()
	assert.Equal(t, 3, stats.Keys)
	assert.Equal(t, 4, stats.Values)
	assert.True(t, stats.Connected)
	assert.Equal(t, int64(1), stats.Resyncs)

	// Changes apply while the table runs, deletions and purges included.
	_, err = kv.PutString(ctx, "tenant.t2.r3", "")
	require.NoError(t, err)
	require.NoError(t, kv.Delete(ctx, "tenant.t1.r1"))
	require.NoError(t, kv.Purge(ctx, "tenant.t3.host.example.com"))
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, []string{"r2"}, lookup(tbl, "t1"))
		assert.Equal(c, []string{"r1", "r3"}, lookup(tbl, "t2"))
		_, ok := tbl.Lookup("t3")
		assert.False(c, ok, "the last value of a key removes the key")
	}, 5*time.Second, 20*time.Millisecond)

	stats = tbl.Stats()
	assert.Equal(t, 2, stats.Keys)
	assert.Equal(t, 3, stats.Values)
	assert.Equal(t, int64(2), stats.Deletes)
}

func TestTableWithoutPrefix(t *testing.T) {
	t.Parallel()

	url, kv := setup(t)
	_, err := kv.PutString(t.Context(), "t1.r1", "")
	require.NoError(t, err)

	tbl := open(t, map[string]any{"url": url, "bucket": bucket})
	assert.Equal(t, []string{"r1"}, lookup(tbl, "t1"))
}

func TestResyncReloads(t *testing.T) {
	t.Parallel()

	url, kv := setup(t)
	_, err := kv.PutString(t.Context(), "t1.r1", "")
	require.NoError(t, err)

	tbl := open(t, map[string]any{"url": url, "bucket": bucket, "resync": "100ms"})
	require.Eventually(t, func() bool { return tbl.Stats().Resyncs >= 3 }, 5*time.Second, 20*time.Millisecond)
	assert.Equal(t, []string{"r1"}, lookup(tbl, "t1"), "a resync keeps the table")
}

func TestMissingBucketIsNotReady(t *testing.T) {
	t.Parallel()

	url := natstest.Start(t)
	tbl, err := natskv.New(validator.New()).Open(
		map[string]any{"url": url, "bucket": "missing"}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	tbl.Start()
	select {
	case <-tbl.Ready():
		t.Fatal("a table without its bucket must not be ready")
	case <-time.After(500 * time.Millisecond):
	}
	require.NoError(t, tbl.Close())
}
