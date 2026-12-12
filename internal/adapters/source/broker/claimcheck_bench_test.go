// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker_test

import (
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/go-tram/tram/internal/adapters/broker/claimcheck"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/natstest"
	"github.com/go-tram/tram/internal/testutil/s3test"
)

// Receives claims of objects in SeaweedFS, which a broker sink with claim
// check published to NATS beforehand, against bodies in the message.
func BenchmarkConsumeClaimCheckS3(b *testing.B) {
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

	run := 0
	for _, body := range []struct {
		name   string
		bytes  int
		inline bool
	}{
		{name: "64KiB", bytes: 64 << 10, inline: true},
		{name: "512KiB", bytes: 512 << 10, inline: true},
		{name: "1MiB", bytes: 1 << 20},
		{name: "8MiB", bytes: 8 << 20},
	} {
		_, payload, marshalErr := (&domain.Event{Logs: bodyLogs(body.bytes)}).MarshalOTLPData()
		if marshalErr != nil {
			b.Fatal(marshalErr)
		}
		for _, claims := range []bool{false, true} {
			if !claims && !body.inline {
				continue
			}
			mode := map[bool]string{false: "inline", true: "claim-check"}[claims]
			b.Run(fmt.Sprintf("%s/workers=8/body=%s", mode, body.name), func(b *testing.B) {
				run++
				name := fmt.Sprintf("claims-%d", run)
				subject := name + ".logs"
				if _, streamErr := js.CreateStream(b.Context(),
					jetstream.StreamConfig{Name: name, Subjects: []string{subject}}); streamErr != nil {
					b.Fatal(streamErr)
				}
				b.Cleanup(func() { _ = js.DeleteStream(b.Context(), name) })
				sinkSpec := map[string]any{"driver": "nats", "nats": map[string]any{"url": url}}
				sourceSpec := map[string]any{
					"driver": "nats", "signal": "logs", "workers": float64(8),
					"nats": map[string]any{"url": url, "stream": name, "subject": subject},
				}
				if claims {
					sinkSpec[claimcheck.Field] = map[string]any{
						"driver": "s3", "s3": store.Options(),
						"key": map[string]any{"logs": fmt.Sprintf("'%s/'", name)},
					}
					sourceSpec[claimcheck.Field] = map[string]any{"driver": "s3", "s3": store.Options()}
				}
				publishWithSink(b, sinkSpec, subject, payload, b.N)
				b.SetBytes(int64(len(payload)))
				consumeWith(b, sourceSpec, 1)
			})
		}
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
