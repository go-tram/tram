// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package e2e_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/sink"
	"github.com/go-tram/tram/internal/adapters/source"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/core"
	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/ports"
)

const isCustomerA = "record.attributes.exists(a, a.key == 'customer' && a.value.string_value == 'A')"

func discard() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

const captureType = "capture"

type captureSink struct {
	name, from string
	fail       string
	// failFirst is how many deliveries fail temporarily before the sink works.
	failFirst atomic.Int64
	// attempts counts the deliveries the sink was asked to handle, the
	// failing ones included; tests watch it to know a refusal happened.
	attempts atomic.Int64

	hold     chan struct{}
	released sync.Once

	mu     sync.Mutex
	events []*domain.Event
}

func (s *captureSink) Name() string { return s.name }
func (s *captureSink) From() string { return s.from }
func (s *captureSink) Stop() error  { return nil }

func (s *captureSink) release() {
	s.released.Do(func() { close(s.hold) })
}

func (s *captureSink) Notify(_ context.Context, e *domain.Event) error {
	s.attempts.Add(1)
	if s.hold != nil {
		<-s.hold
	}
	if s.failFirst.Add(-1) >= 0 {
		return errors.New("sink unavailable for now")
	}
	switch s.fail {
	case "temporary":
		return errors.New("sink unavailable")
	case "permanent":
		return fmt.Errorf("%w: sink refused data", domain.ErrEventRejected)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, e)
	return nil
}

func (s *captureSink) received() []*domain.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]*domain.Event(nil), s.events...)
}

type captureFactory struct {
	real ports.Factory[domain.SinkSpec, domain.Sink]

	mu    sync.Mutex
	sinks map[string]*captureSink
}

func (f *captureFactory) New(spec domain.SinkSpec, line domain.LineContext) (domain.Sink, error) {
	if spec.Type != captureType {
		return f.real.New(spec, line)
	}
	fail, _ := spec.Spec["fail"].(string)
	s := &captureSink{name: spec.Name, from: spec.From, fail: fail}
	if n, ok := spec.Spec["fail_first"].(float64); ok {
		s.failFirst.Store(int64(n))
	}
	if hold, _ := spec.Spec["hold"].(bool); hold {
		s.hold = make(chan struct{})
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.sinks[spec.Name] = s
	return s, nil
}

func (f *captureFactory) sink(t *testing.T, name string) *captureSink {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	s, ok := f.sinks[name]
	require.True(t, ok, "sink %q was not created", name)
	return s
}

type pipeline struct {
	core    *core.Core
	sinks   *captureFactory
	in      domain.SourceSpec
	metrics domain.MetricsSpec
	baseURL string
}

func newPipeline(t *testing.T, stages []domain.StageSpec, sinks []domain.SinkSpec) *pipeline {
	t.Helper()
	return newPipelineWithMetrics(t, domain.MetricsSpec{}, stages, sinks)
}

// newPipelineWithMetrics is newPipeline whose line records the metrics
// that metrics chooses.
func newPipelineWithMetrics(
	t *testing.T,
	metrics domain.MetricsSpec,
	stages []domain.StageSpec,
	sinks []domain.SinkSpec,
) *pipeline {
	t.Helper()
	p := newEmptyPipeline(t, domain.SourceSpec{})
	p.metrics = metrics
	port := onFreePort(t, 0, func(port int) error {
		p.in = domain.SourceSpec{Name: "in", Type: "otlp", Spec: map[string]any{"http_port": float64(port)}}
		return p.tryUpdate(stages, sinks)
	})
	p.baseURL = fmt.Sprintf("http://127.0.0.1:%d", port)
	return p
}

func newLine(t *testing.T, in domain.SourceSpec, stages []domain.StageSpec, sinks []domain.SinkSpec) *pipeline {
	t.Helper()
	p := newEmptyPipeline(t, in)
	p.update(t, stages, sinks)
	return p
}

// newEmptyPipeline is a core with capture sinks and no line yet.
func newEmptyPipeline(t *testing.T, in domain.SourceSpec) *pipeline {
	t.Helper()
	p := &pipeline{
		sinks: &captureFactory{
			real:  sink.NewFactory(discard(), sink.WithDataDir(t.TempDir())),
			sinks: map[string]*captureSink{},
		},
		in: in,
	}
	p.core = core.New(
		context.Background(),
		discard(),
		source.NewFactory(discard(), source.WithDataDir(t.TempDir())),
		stage.NewFactory(discard()),
		p.sinks,
	)
	t.Cleanup(func() { _ = p.core.Close(context.Background()) })
	return p
}

func (p *pipeline) update(t *testing.T, stages []domain.StageSpec, sinks []domain.SinkSpec) {
	t.Helper()
	require.NoError(t, p.tryUpdate(stages, sinks))
}

func (p *pipeline) tryUpdate(stages []domain.StageSpec, sinks []domain.SinkSpec) error {
	_, err := p.core.UpsertLine(
		context.Background(),
		domain.LineSpec{Name: "e2e", Source: p.in, Stages: stages, Sinks: sinks, Metrics: p.metrics},
	)
	return err
}

func (p *pipeline) post(t *testing.T, logs *logspb.LogsData, timeout time.Duration) int {
	t.Helper()
	return p.postTo(t, "/v1/logs", logs, timeout)
}

func (p *pipeline) postTo(t *testing.T, path string, payload proto.Message, timeout time.Duration) int {
	t.Helper()
	body, err := proto.Marshal(payload)
	require.NoError(t, err)
	client := &http.Client{Timeout: timeout}
	resp, err := client.Post(p.baseURL+path, "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// postWithHeader posts logs with one request header, e.g. the one an ingress
// sets, and returns the status.
func (p *pipeline) postWithHeader(t *testing.T, logs *logspb.LogsData, name, value string) int {
	t.Helper()
	body, err := proto.Marshal(logs)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, p.baseURL+"/v1/logs", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set(name, value)
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

func (p *pipeline) postConcurrently(t *testing.T, requests ...*logspb.LogsData) []int {
	t.Helper()
	codes := make([]int, len(requests))
	var wg sync.WaitGroup
	for i, r := range requests {
		wg.Go(func() { codes[i] = p.post(t, r, 10*time.Second) })
	}
	wg.Wait()
	return codes
}

// portAttempts bounds how often onFreePort tries new ports.
const portAttempts = 5

// onFreePort runs create, which opens a port, e.g. by creating a line with
// an OTLP source, and returns the port it used. freePort finds a port that is
// free only for now: a parallel test may take it before create listens on
// it, and then create runs again on a new port. preferred, if not 0, is
// tried first.
func onFreePort(t *testing.T, preferred int, create func(port int) error) int {
	t.Helper()
	port := preferred
	for attempt := 1; ; attempt++ {
		if port == 0 {
			port = freePort(t)
		}
		err := create(port)
		if err == nil {
			return port
		}
		if !errors.Is(err, domain.ErrPortUnavailable) || attempt == portAttempts {
			require.NoError(t, err, "port %d, attempt %d", port, attempt)
		}
		port = 0
	}
}

// freePort returns a port that is free now on all interfaces, where sources
// listen; see onFreePort to listen on it.
func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", ":0")
	require.NoError(t, err)
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

type rec struct{ id, customer string }

func request(service string, records ...rec) *logspb.LogsData {
	sl := &logspb.ScopeLogs{Scope: &commonpb.InstrumentationScope{Name: "e2e"}}
	for _, r := range records {
		sl.LogRecords = append(sl.LogRecords, &logspb.LogRecord{
			Body:       &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: r.id}},
			Attributes: []*commonpb.KeyValue{stringAttr("customer", r.customer)},
		})
	}
	return &logspb.LogsData{ResourceLogs: []*logspb.ResourceLogs{{
		Resource:  &resourcepb.Resource{Attributes: []*commonpb.KeyValue{stringAttr("service.name", service)}},
		ScopeLogs: []*logspb.ScopeLogs{sl},
	}}}
}

func stringAttr(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func arrived(events []*domain.Event) []string {
	var out []string
	for _, e := range events {
		for _, rl := range e.Logs.GetResourceLogs() {
			service := serviceName(rl.GetResource().GetAttributes())
			for _, sl := range rl.GetScopeLogs() {
				for _, r := range sl.GetLogRecords() {
					out = append(
						out,
						fmt.Sprintf("%s/%s/%s", service, sl.GetScope().GetName(), r.GetBody().GetStringValue()),
					)
				}
			}
		}
	}
	return out
}

// serviceName returns the last service.name of the attributes.
func serviceName(attributes []*commonpb.KeyValue) string {
	service := ""
	for _, a := range attributes {
		if a.GetKey() == "service.name" {
			service = a.GetValue().GetStringValue()
		}
	}
	return service
}

func captureSinkSpec(name, from string) domain.SinkSpec {
	return domain.SinkSpec{Name: name, Type: captureType, From: from}
}

func customerFilter(name, from, expression string) domain.StageSpec {
	return domain.StageSpec{Name: name, Type: "filter", From: from, Spec: map[string]any{
		"driver": "cel",
		"cel":    map[string]any{"logs": expression},
	}}
}
