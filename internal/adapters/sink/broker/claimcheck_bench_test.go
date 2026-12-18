// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker_test

import (
	"crypto/rand"
	"encoding/base64"
	"log/slog"
	"maps"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/adapters/sink/broker"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/amqptest"
	"github.com/go-tram/tram/internal/testutil/benchcpu"
	"github.com/go-tram/tram/internal/testutil/kafkatest"
	"github.com/go-tram/tram/internal/testutil/natstest"
	"github.com/go-tram/tram/internal/testutil/s3test"
)

// claimBody is a body size of the claim check benchmarks.
type claimBody struct {
	name  string
	bytes int
	// inline also measures the body in the message; NATS refuses messages
	// above 1 MB by default.
	inline bool
}

func claimBodies() []claimBody {
	return []claimBody{
		{name: "64KiB", bytes: 64 << 10, inline: true},
		{name: "512KiB", bytes: 512 << 10, inline: true},
		{name: "1MiB", bytes: 1 << 20},
		{name: "8MiB", bytes: 8 << 20},
	}
}

// bodyLogs is one log record whose body makes the message about size bytes;
// it is random, so it does not compress.
func bodyLogs(size int) *logspb.LogsData {
	raw := make([]byte, size*3/4)
	_, _ = rand.Read(raw)
	return &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		ScopeLogs: []*logspb.ScopeLogs{{LogRecords: []*logspb.LogRecord{{
			Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{
				StringValue: base64.StdEncoding.EncodeToString(raw),
			}},
		}}}},
	}}}
}

// Publishes to NATS with the claim check storing in SeaweedFS, against the
// body in the message where NATS takes it.
func BenchmarkNotifyClaimCheckS3(b *testing.B) {
	store := s3test.Start(b)
	url := natstest.Start(b)
	nc, err := nats.Connect(url)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		b.Fatal(err)
	}
	if _, err = js.CreateStream(b.Context(), jetstream.StreamConfig{
		Name: "bench", Subjects: []string{"bench.>"}, MaxBytes: 1 << 30, MaxAge: 60e9,
	}); err != nil {
		b.Fatal(err)
	}
	natsSpec := map[string]any{"driver": "nats", "nats": map[string]any{"url": url}}
	for _, body := range claimBodies() {
		if body.inline {
			b.Run("inline/body="+body.name, func(b *testing.B) {
				benchmarkClaimCheck(b, natsSpec, "'bench.inline'", nil, body.bytes)
			})
		}
		b.Run("claim-check/body="+body.name, func(b *testing.B) {
			benchmarkClaimCheck(b, natsSpec, "'bench.claims'", store, body.bytes)
		})
	}
}

// Publishes claims to Kafka; the claim check works the same with every broker.
func BenchmarkNotifyClaimCheckS3Kafka(b *testing.B) {
	store := s3test.Start(b)
	brokers := kafkatest.Start(b)
	kafkatest.CreateTopic(b, brokers, "bench-claims", 1)
	seeds := make([]any, len(brokers))
	for i, s := range brokers {
		seeds[i] = s
	}
	b.Run("claim-check/body=1MiB", func(b *testing.B) {
		benchmarkClaimCheck(b, map[string]any{"driver": "kafka", "kafka": map[string]any{"brokers": seeds}},
			"'bench-claims'", store, 1<<20)
	})
}

// Publishes claims to ActiveMQ Artemis.
func BenchmarkNotifyClaimCheckS3AMQP(b *testing.B) {
	store := s3test.Start(b)
	artemis := amqptest.Start(b)
	artemis.CreateQueue(b, "bench.claims")
	b.Run("claim-check/body=1MiB", func(b *testing.B) {
		benchmarkClaimCheck(b, map[string]any{"driver": "amqp", "amqp": map[string]any{"url": artemis.URL}},
			"'bench.claims'", store, 1<<20)
	})
}

// benchmarkClaimCheck sends one event of a body of size bytes per operation;
// with a store, through its claim check.
func benchmarkClaimCheck(b *testing.B, driverSpec map[string]any, destination string, store any, size int) {
	b.Helper()
	spec := map[string]any{"destination": map[string]any{"logs": destination}}
	maps.Copy(spec, driverSpec)
	if s, ok := store.(s3test.Store); ok {
		spec[claimcheck.Field] = map[string]any{
			"driver": "s3", "s3": s.Options(), "key": map[string]any{"logs": "'bench/'"},
		}
	}
	sink, err := broker.New(domain.SinkSpec{Name: "broker", From: "in", Spec: spec},
		validator.New(validator.WithRequiredStructEnabled()), slog.New(slog.DiscardHandler), domain.LineContext{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sink.Stop() })
	event := &domain.Event{Logs: bodyLogs(size)}

	b.SetBytes(int64(size))
	b.ReportAllocs()
	cpu := benchcpu.Start()
	for b.Loop() {
		if notifyErr := sink.Notify(b.Context(), event); notifyErr != nil {
			b.Fatal(notifyErr)
		}
	}
	cpu.Report(b)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "events/s")
}
