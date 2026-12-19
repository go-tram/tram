// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck_test

import (
	"context"
	"log/slog"
	"testing"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/adapters/stage/sequencecheck"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/testutil/benchcpu"
	"github.com/go-tram/tram/internal/testutil/otlpgen"
)

// discard is the subscriber at the end of the benchmarked stages.
type discard struct{}

func (discard) Name() string                                { return "discard" }
func (discard) From() string                                { return "" }
func (discard) Stop() error                                 { return nil }
func (discard) Notify(context.Context, *domain.Event) error { return nil }

// BenchmarkNotifyLogs checks the numbers of events the sequence stage
// numbered by team, two keys per event. Every iteration runs the sequence
// stage and the check, so every number is new; the cost of the check is
// the difference to the sequence stage's own benchmark. with-key names the
// key of every number, with-metrics records into an SDK meter provider.
func BenchmarkNotifyLogs(b *testing.B) {
	sdk := func() metric.MeterProvider {
		return sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	}
	cases := []struct {
		name     string
		spec     map[string]any
		provider metric.MeterProvider
	}{
		{name: "check", spec: map[string]any{}, provider: otel.GetMeterProvider()},
		{
			name:     "check-with-key",
			spec:     map[string]any{"key": map[string]any{"logs": "record.attributes.get_attr('team')"}},
			provider: otel.GetMeterProvider(),
		},
		{name: "check-with-metrics", spec: map[string]any{}, provider: sdk()},
	}
	v := validator.New(validator.WithRequiredStructEnabled())
	logger := slog.New(slog.DiscardHandler)
	for _, c := range cases {
		check, err := sequencecheck.New(domain.StageSpec{Name: "check", From: "seq", Spec: c.spec},
			v, logger, c.provider, domain.LineContext{Name: "line"})
		if err != nil {
			b.Fatal(err)
		}
		if err = check.Subscribe(discard{}); err != nil {
			b.Fatal(err)
		}
		seq, err := sequence.New(domain.StageSpec{Name: "seq", From: "source", Spec: map[string]any{
			"key": map[string]any{"logs": "record.attributes.get_attr('team')"},
		}}, v, logger, otel.GetMeterProvider(), domain.LineContext{Name: "line"})
		if err != nil {
			b.Fatal(err)
		}
		if err = seq.Subscribe(check); err != nil {
			b.Fatal(err)
		}
		for _, shape := range otlpgen.Shapes() {
			shape.Teams = 2
			event := &domain.Event{Logs: otlpgen.Logs(shape)}

			b.Run(c.name+"/"+shape.String(), func(b *testing.B) {
				b.ReportAllocs()
				cpu := benchcpu.Start()
				for b.Loop() {
					if notifyErr := seq.Notify(b.Context(), event); notifyErr != nil {
						b.Fatal(notifyErr)
					}
				}
				cpu.Report(b)
				b.ReportMetric(float64(shape.Records*b.N)/b.Elapsed().Seconds(), "records/s")
			})
		}
		_ = check.Stop()
	}
}
