// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker_test

import (
	"cmp"
	"errors"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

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
	"github.com/go-tram/tram/internal/adapters/sink/broker"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/benchcpu"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

const byTeamPrefix = "record.attributes.get_attr('team') + '/'"

func newClaimSink(
	t *testing.T, m *brokertest.Memory, store *claimchecktest.Memory, spec map[string]any,
) (*broker.Sink, error) {
	t.Helper()
	s, err := broker.NewWithStores(domain.SinkSpec{Name: "out", From: "in", Spec: spec},
		validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
		driver.Set[contract.PublisherDriver]{brokertest.MemoryName: m},
		driver.Set[objectstorage.Driver]{claimchecktest.Name: store})
	if err == nil {
		t.Cleanup(func() { _ = s.Stop() })
	}
	return s, err
}

// claimSpec is a memory sink with a claim check; extra is merged into the
// claim check's settings.
func claimSpec(extra map[string]any) map[string]any {
	settings := map[string]any{
		"driver":            claimchecktest.Name,
		claimchecktest.Name: map[string]any{},
		"key":               map[string]any{"logs": byTeamPrefix},
	}
	maps.Copy(settings, extra)
	return memorySpec(map[string]any{claimcheck.Field: settings})
}

// claimed returns the claims of the published messages, by destination.
func claimed(t *testing.T, published []contract.Message) map[string]claimcheck.Claim {
	t.Helper()
	claims := map[string]claimcheck.Claim{}
	for _, msg := range published {
		claim, ok, err := claimcheck.Unmarshal(msg.Body)
		require.NoError(t, err)
		require.True(t, ok, "message to %s holds no claim", msg.Destination)
		claims[msg.Destination] = claim
	}
	return claims
}

func TestClaimCheckRejectsInvalidSpecs(t *testing.T) {
	t.Parallel()

	tests := map[string]map[string]any{
		"no key":                   claimSpec(map[string]any{"key": map[string]any{}}),
		"key of a signal not sent": claimSpec(map[string]any{"key": map[string]any{"traces": "'t/'"}}),
		"invalid key CEL":          claimSpec(map[string]any{"key": map[string]any{"logs": "'t' +"}}),
		"negative threshold":       claimSpec(map[string]any{"threshold_bytes": float64(-1)}),
		"invalid timeout":          claimSpec(map[string]any{"timeout": "soon"}),
		"unknown store driver":     claimSpec(map[string]any{"driver": "gcs"}),
		"unknown field":            claimSpec(map[string]any{"bucket": "b"}),
		"options of the store absent": memorySpec(map[string]any{claimcheck.Field: map[string]any{
			"driver": claimchecktest.Name, "key": map[string]any{"logs": byTeamPrefix},
		}}),
	}
	for name, spec := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := newClaimSink(t, brokertest.NewMemory(0), claimchecktest.NewMemory(), spec)
			require.Error(t, err)
		})
	}
}

// Every destination and key prefix becomes one object; the broker carries
// only the claims, and each object holds what the message would have held.
func TestClaimCheckStoresBodiesPerKey(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	store := claimchecktest.NewMemory()
	s, err := newClaimSink(t, m, store, claimSpec(nil))
	require.NoError(t, err)

	logs := otlpgen.Logs(otlpgen.Shape{Records: 6, Resources: 1, Teams: 3, Attributes: 1})
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Logs: logs}))

	claims := claimed(t, m.Published())
	require.Len(t, claims, 3)
	require.Len(t, store.Keys(), 3)
	records := 0
	for destination, claim := range claims {
		team := strings.TrimPrefix(destination, "out.")
		assert.True(t, strings.HasPrefix(claim.Key, team+"/"), "object of %s under %s", destination, claim.Key)
		assert.True(t, strings.HasSuffix(claim.Key, ".otlp.pb"), claim.Key)

		object, ok := store.Object(claim.Key)
		require.True(t, ok)
		event, decodeErr := domain.UnmarshalOTLPData(domain.SignalLogs, object.Body)
		require.NoError(t, decodeErr)
		records += event.RecordCount()
		for _, r := range event.Logs.GetResourceLogs()[0].GetScopeLogs()[0].GetLogRecords() {
			assert.Equal(t, team, r.GetAttributes()[0].GetValue().GetStringValue())
		}
	}
	assert.Equal(t, 6, records)
}

// One destination with several key prefixes publishes a claim per prefix.
func TestClaimCheckSplitsADestinationByKey(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	store := claimchecktest.NewMemory()
	s, err := newClaimSink(t, m, store, memorySpec(map[string]any{
		"destination": map[string]any{"logs": "'out.all'"},
		claimcheck.Field: map[string]any{
			"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{},
			"key": map[string]any{"logs": byTeamPrefix + " + timefmt('%Y/')"},
		},
	}))
	require.NoError(t, err)

	logs := otlpgen.Logs(otlpgen.Shape{Records: 4, Resources: 1, Teams: 2, Attributes: 1})
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Logs: logs}))

	published := m.Published()
	require.Len(t, published, 2)
	year := time.Now().UTC().Format("2006")
	var prefixes []string
	for _, msg := range published {
		assert.Equal(t, "out.all", msg.Destination)
		claim, ok, claimErr := claimcheck.Unmarshal(msg.Body)
		require.NoError(t, claimErr)
		require.True(t, ok)
		prefixes = append(prefixes, claim.Key[:strings.LastIndex(claim.Key, "/")+1])
	}
	assert.ElementsMatch(t, []string{"team-0/" + year + "/", "team-1/" + year + "/"}, prefixes)
}

// Each claim is a CloudEvent whose type names the signal of its object and
// whose source names the sink.
func TestClaimCheckNamesSignalAndSink(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	store := claimchecktest.NewMemory()
	s, err := newClaimSink(t, m, store, memorySpec(map[string]any{
		"destination": map[string]any{"logs": "'out.logs'", "metrics": "'out.metrics'"},
		claimcheck.Field: map[string]any{
			"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{},
			"key": map[string]any{"logs": "'l/'", "metrics": "'m/'"},
		},
	}))
	require.NoError(t, err)

	shape := otlpgen.Shape{Records: 1, Resources: 1, Teams: 1, Attributes: 1}
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Logs: otlpgen.Logs(shape)}))
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Metrics: otlpgen.Metrics(shape)}))

	claims := claimed(t, m.Published())
	require.Len(t, claims, 2)
	assert.Equal(t, "io.github.go-tram.otlp.logs", claims["out.logs"].Type)
	assert.Equal(t, "io.github.go-tram.otlp.metrics", claims["out.metrics"].Type)
	for _, claim := range claims {
		assert.Equal(t, "/tram/sinks/out", claim.Source)
		assert.Contains(t, claim.Key, claim.ID)
	}
}

// The object is compressed like a message body would be, and labelled so.
func TestClaimCheckCompressesObjects(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	store := claimchecktest.NewMemory()
	spec := claimSpec(nil)
	spec["compression"] = compression.Zstd
	s, err := newClaimSink(t, m, store, spec)
	require.NoError(t, err)

	logs := otlpgen.Logs(otlpgen.Shape{Records: 2, Resources: 1, Teams: 1, Attributes: 1})
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Logs: logs}))

	for _, claim := range claimed(t, m.Published()) {
		assert.True(t, strings.HasSuffix(claim.Key, ".otlp.pb.zst"), claim.Key)
		object, ok := store.Object(claim.Key)
		require.True(t, ok)
		assert.Equal(t, compression.Zstd, object.ContentEncoding)
		body, decodeErr := compression.Decompress(object.Body)
		require.NoError(t, decodeErr)
		event, decodeErr := domain.UnmarshalOTLPData(domain.SignalLogs, body)
		require.NoError(t, decodeErr)
		assert.Equal(t, 2, event.RecordCount())
	}
}

// Bodies up to the threshold stay in the message, larger ones are stored; a
// body above the broker's limit is stored whatever the threshold.
func TestClaimCheckThreshold(t *testing.T) {
	t.Parallel()

	small := otlpgen.Logs(otlpgen.Shape{Records: 1, Resources: 1, Teams: 1, Attributes: 1})
	large := largeLogs(50)
	tests := []struct {
		name      string
		logs      *domain.Event
		threshold int
		maxSize   int
		stored    bool
	}{
		{name: "small", logs: &domain.Event{Logs: small}},
		{name: "large", logs: &domain.Event{Logs: large}, stored: true},
		{name: "below the threshold, above the broker's limit", logs: &domain.Event{Logs: large}, threshold: 1 << 20,
			maxSize: 1024, stored: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := brokertest.NewMemory(tt.maxSize)
			store := claimchecktest.NewMemory()
			threshold := cmp.Or(tt.threshold, 4096)
			s, err := newClaimSink(t, m, store, claimSpec(map[string]any{
				"threshold_bytes": float64(threshold), "key": map[string]any{"logs": "'all/'"},
			}))
			require.NoError(t, err)

			require.NoError(t, s.Notify(t.Context(), tt.logs))
			published := m.Published()
			require.Len(t, published, 1)
			_, isClaim, err := claimcheck.Unmarshal(published[0].Body)
			require.NoError(t, err)
			assert.Equal(t, tt.stored, isClaim)
			assert.Len(t, store.Keys(), map[bool]int{false: 0, true: 1}[tt.stored])
		})
	}
}

// Signals without a key stay in the message.
func TestClaimCheckOnlyForSignalsWithKey(t *testing.T) {
	t.Parallel()

	m := brokertest.NewMemory(0)
	store := claimchecktest.NewMemory()
	spec := claimSpec(nil)
	spec["destination"] = map[string]any{"logs": "'out.logs'", "traces": "'out.traces'"}
	s, err := newClaimSink(t, m, store, spec)
	require.NoError(t, err)

	shape := otlpgen.Shape{Records: 2, Resources: 1, Teams: 1, Attributes: 1}
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Logs: otlpgen.Logs(shape)}))
	require.NoError(t, s.Notify(t.Context(), &domain.Event{Traces: otlpgen.Traces(shape)}))

	byDestination := map[string][]byte{}
	for _, msg := range m.Published() {
		byDestination[msg.Destination] = msg.Body
	}
	_, isClaim, err := claimcheck.Unmarshal(byDestination["out.logs"])
	require.NoError(t, err)
	assert.True(t, isClaim, "logs have a key")
	event, err := domain.UnmarshalOTLPData(domain.SignalTraces, byDestination["out.traces"])
	require.NoError(t, err, "traces have none and stay in the message")
	assert.Equal(t, 2, event.RecordCount())
}

// An event whose key no object can be stored under is rejected, and one whose
// upload fails is retried; neither publishes anything.
func TestClaimCheckRejectsOrFails(t *testing.T) {
	t.Parallel()

	logs := otlpgen.Logs(otlpgen.Shape{Records: 4, Resources: 1, Teams: 2, Attributes: 1})
	tests := []struct {
		name     string
		key      string
		failing  bool
		rejected bool
	}{
		{name: "key the store refuses", key: "'bad/'", rejected: true},
		{name: "key not a string", key: "1", rejected: true},
		{name: "store down", key: byTeamPrefix, failing: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			m := brokertest.NewMemory(0)
			store := claimchecktest.NewMemory()
			store.Fail(tt.failing)
			s, err := newClaimSink(t, m, store, claimSpec(map[string]any{"key": map[string]any{"logs": tt.key}}))
			require.NoError(t, err)

			err = s.Notify(t.Context(), &domain.Event{Logs: logs})
			require.Error(t, err)
			assert.Equal(t, tt.rejected, errors.Is(err, domain.ErrEventRejected))
			assert.Empty(t, m.Published())
		})
	}
}

func TestClaimCheckCheck(t *testing.T) {
	t.Parallel()

	// Check resolves the real drivers: the broker's and s3.
	spec := map[string]any{
		"driver": "nats", "nats": map[string]any{"url": "nats://localhost:4222"},
		"destination": map[string]any{"logs": "'out'"},
		claimcheck.Field: map[string]any{
			"driver": "s3", "s3": map[string]any{"endpoint": "http://localhost:9000", "bucket": "otlp"},
			"key": map[string]any{"logs": "'all/'"},
		},
	}
	v := validator.New(validator.WithRequiredStructEnabled())
	require.NoError(t, broker.Check(domain.SinkSpec{Name: "out", From: "in", Spec: spec}, v))

	spec[claimcheck.Field].(map[string]any)["s3"] = map[string]any{"endpoint": "localhost", "bucket": "otlp"}
	require.Error(t, broker.Check(domain.SinkSpec{Name: "out", From: "in", Spec: spec}, v))
}

// The sink with and without claim check on the in-memory broker and store,
// so the difference is the claim check's own cost: grouping by key, checksum
// and claims; a real store adds its uploads.
func BenchmarkNotifyClaimCheck(b *testing.B) {
	shape := otlpgen.Shape{Records: 1000, Resources: 10, Teams: 10, Attributes: 4}
	event := &domain.Event{Logs: otlpgen.Logs(shape)}
	for name, settings := range map[string]map[string]any{
		"inline": nil,
		"claim-check": {
			"driver": claimchecktest.Name, claimchecktest.Name: map[string]any{},
			"key": map[string]any{"logs": byTeamPrefix},
		},
	} {
		spec := memorySpec(nil)
		if settings != nil {
			spec[claimcheck.Field] = settings
		}
		s, err := broker.NewWithStores(domain.SinkSpec{Name: "out", From: "in", Spec: spec},
			validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler),
			driver.Set[contract.PublisherDriver]{brokertest.MemoryName: brokertest.NewMemory(0)},
			driver.Set[objectstorage.Driver]{claimchecktest.Name: claimchecktest.NewMemory()})
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = s.Stop() })
		b.Run(name+"/"+shape.String(), func(b *testing.B) {
			b.ReportAllocs()
			cpu := benchcpu.Start()
			for b.Loop() {
				if notifyErr := s.Notify(b.Context(), event); notifyErr != nil {
					b.Fatal(notifyErr)
				}
			}
			cpu.Report(b)
			b.ReportMetric(float64(shape.Records*b.N)/b.Elapsed().Seconds(), "records/s")
		})
	}
}
