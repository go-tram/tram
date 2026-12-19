// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence_test

import (
	"log/slog"
	"testing"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/benchcpu"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

// BenchmarkNotifyLogs numbers the records of an event by their team, two
// keys per event. with-metrics records the stage's metrics into an SDK meter
// provider, the others into the global one, a no-op in benchmarks.
func BenchmarkNotifyLogs(b *testing.B) {
	cases := []struct {
		name     string
		key      string
		provider metric.MeterProvider
	}{
		{name: "record-key", key: "record.attributes.get_attr('team')", provider: otel.GetMeterProvider()},
		{name: "resource-key", key: "resource.attributes.get_attr('service.name')", provider: otel.GetMeterProvider()},
		{
			name: "record-key-with-metrics", key: "record.attributes.get_attr('team')",
			provider: sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader())),
		},
	}
	for _, c := range cases {
		s, err := sequence.New(
			domain.StageSpec{Name: "seq", From: "source", Spec: map[string]any{
				"key": map[string]any{"logs": c.key},
			}},
			validator.New(validator.WithRequiredStructEnabled()),
			slog.New(slog.DiscardHandler),
			c.provider,
			domain.LineContext{Name: "line"},
		)
		if err != nil {
			b.Fatal(err)
		}
		for _, shape := range otlpgen.Shapes() {
			shape.Teams = 2
			event := &domain.Event{Logs: otlpgen.Logs(shape)}

			b.Run(c.name+"/"+shape.String(), func(b *testing.B) {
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
}
