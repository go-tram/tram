// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker_test

import (
	"log/slog"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	contract "github.com/go-tram/tram/internal/adapters/broker"
	"github.com/go-tram/tram/internal/adapters/broker/brokertest"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/broker/claimcheck/claimchecktest"
	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/source/broker"
	"github.com/go-tram/tram/internal/core/domain"
)

func newClaimSource(m *brokertest.Memory, store *claimchecktest.Memory, s map[string]any) (*broker.Source, error) {
	return broker.NewWithStores(domain.SourceSpec{Name: "in", Spec: s},
		validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
		driver.Set[contract.SubscriberDriver]{brokertest.MemoryName: m},
		driver.Set[objectstorage.Driver]{claimchecktest.Name: store})
}

func claimSourceSpec() map[string]any {
	return spec(map[string]any{claimcheck.Field: map[string]any{
		"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{},
	}})
}

// put stores body as the broker sink would and returns its claim.
func put(t *testing.T, store *claimchecktest.Memory, body []byte) []byte {
	t.Helper()
	claim, err := claimcheck.NewWriter(store, compression.None, 0, "/tram/sinks/test").
		Put(t.Context(), domain.SignalLogs, "tenant-a/", body)
	require.NoError(t, err)
	return claim
}

func TestClaimCheckRejectsInvalidSpecs(t *testing.T) {
	t.Parallel()

	for name, settings := range map[string]any{
		"no object":       "memory",
		"no driver":       map[string]any{},
		"unknown driver":  map[string]any{"driver": "gcs", "gcs": map[string]any{}},
		"no options":      map[string]any{"driver": claimchecktest.Name},
		"invalid timeout": map[string]any{"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{}, "timeout": "x"},
		"unknown field":   map[string]any{"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{}, "key": "k"},
	} {
		_, err := newClaimSource(brokertest.NewMemory(0), claimchecktest.NewMemory(),
			spec(map[string]any{claimcheck.Field: settings}))
		require.Error(t, err, name)
	}
}

// A source with claim check reads claims and inline bodies alike; it rejects
// claims whose object is gone or corrupt, and retries those it cannot fetch
// for now.
func TestClaimCheckDeliveryOutcomes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		body    func(t *testing.T, store *claimchecktest.Memory) []byte
		failing bool
		want    brokertest.Outcome
	}{
		{name: "claim", want: brokertest.Outcome{Acked: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte { return put(t, store, logsBody(t, 3)) }},
		{name: "compressed claim", want: brokertest.Outcome{Acked: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte {
				compress, err := compression.Compressor(compression.Zstd)
				require.NoError(t, err)
				body, err := compress(logsBody(t, 3))
				require.NoError(t, err)
				return put(t, store, body)
			}},
		{name: "inline", want: brokertest.Outcome{Acked: 1},
			body: func(t *testing.T, _ *claimchecktest.Memory) []byte { return logsBody(t, 3) }},
		{name: "object missing", want: brokertest.Outcome{Rejected: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte {
				claim := put(t, store, logsBody(t, 3))
				store.Delete(store.Keys()[0])
				return claim
			}},
		{name: "object corrupt", want: brokertest.Outcome{Rejected: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte {
				body := logsBody(t, 3)
				claim := put(t, store, body)
				body[len(body)-1] ^= 0xff
				store.Set(store.Keys()[0], body)
				return claim
			}},
		{name: "object not OTLP", want: brokertest.Outcome{Rejected: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte {
				return put(t, store, []byte{0xff, 0xff, 0xff})
			}},
		{name: "store down", failing: true, want: brokertest.Outcome{Retried: 1},
			body: func(t *testing.T, store *claimchecktest.Memory) []byte { return put(t, store, logsBody(t, 3)) }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := brokertest.NewMemory(0)
			store := claimchecktest.NewMemory()
			m.Declare(logsSubject, "d")
			m.Inject(logsSubject, tt.body(t, store))
			store.Fail(tt.failing)
			src, err := newClaimSource(m, store, claimSourceSpec())
			require.NoError(t, err)
			c := &collector{}
			run(t, src, c)

			require.Eventually(t, func() bool { return m.Outcome(logsSubject, "d") == tt.want }, waitFor, tick)
			if tt.want.Acked == 1 {
				require.Equal(t, 1, c.count())
				assert.Equal(t, 3, c.events[0].RecordCount())
			}
		})
	}
}

// A source without claim check does not fetch: a claim is no OTLP data.
func TestClaimWithoutClaimCheckIsRejected(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	m.Declare(logsSubject, "d")
	m.Inject(logsSubject, put(t, claimchecktest.NewMemory(), logsBody(t, 3)))
	src, err := newSource(m, spec(nil))
	require.NoError(t, err)
	run(t, src, &collector{})

	require.Eventually(t, func() bool {
		return m.Outcome(logsSubject, "d") == brokertest.Outcome{Rejected: 1}
	}, waitFor, tick)
}

func TestClaimCheckCheck(t *testing.T) {
	t.Parallel()

	// Check resolves the real drivers: the broker's and s3.
	s := map[string]any{
		"driver": "nats", "signal": "logs",
		"nats": map[string]any{"url": "nats://localhost:4222", "stream": "s", "subject": "in", "durable": "d"},
		claimcheck.Field: map[string]any{
			"driver": "s3", "s3": map[string]any{"endpoint": "http://localhost:9000", "bucket": "otlp"},
		},
	}
	v := validator.New(validator.WithRequiredStructEnabled())
	require.NoError(t, broker.Check(domain.SourceSpec{Name: "in", Spec: s}, v))

	s[claimcheck.Field].(map[string]any)["s3"] = map[string]any{"endpoint": "localhost", "bucket": "otlp"}
	require.Error(t, broker.Check(domain.SourceSpec{Name: "in", Spec: s}, v))
}
