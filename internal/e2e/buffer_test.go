// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package e2e_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/sink"
	"github.com/go-tram/tram/internal/adapters/source"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/core"
	"github.com/go-tram/tram/internal/core/domain"
)

// bufferedPipeline runs a writer line, OTLP source to a buffer sink, and a
// reader line, buffer source to a capture sink, on one instance with one
// data directory, so both share the queue file.
type bufferedPipeline struct {
	core    *core.Core
	sinks   *captureFactory
	baseURL string
}

func newBufferedPipeline(t *testing.T, readerSink domain.SinkSpec) *bufferedPipeline {
	t.Helper()
	p := newBufferedWriter(t, nil)
	p.startReader(t, readerSink)
	return p
}

// newBufferedWriter runs only the writer line, OTLP source to a buffer sink
// with the given options beyond the defaults, on a fresh data directory.
// Tests that need the queue to fill start their reader later, so nothing
// drains it while it does.
func newBufferedWriter(t *testing.T, writerExtra map[string]any) *bufferedPipeline {
	t.Helper()
	dataDir := t.TempDir()
	p := &bufferedPipeline{
		sinks: &captureFactory{
			real:  sink.NewFactory(discard(), sink.WithDataDir(dataDir)),
			sinks: map[string]*captureSink{},
		},
	}
	p.core = core.New(
		context.Background(),
		discard(),
		source.NewFactory(discard(), source.WithDataDir(dataDir)),
		stage.NewFactory(discard()),
		p.sinks,
	)
	t.Cleanup(func() { _ = p.core.Close(context.Background()) })

	spec := map[string]any{
		"driver": "sqlite", "sqlite": map[string]any{},
		"queue": "outbox", "max_age": "1h",
	}
	maps.Copy(spec, writerExtra)
	port := onFreePort(t, 0, func(port int) error {
		_, err := p.core.UpsertLine(context.Background(), domain.LineSpec{
			Name: "writer",
			Source: domain.SourceSpec{
				Name: "in", Type: "otlp", Spec: map[string]any{"http_port": float64(port)},
			},
			Sinks: []domain.SinkSpec{{
				Name: "outbox", Type: "buffer", From: "in", Spec: spec,
			}},
		})
		return err
	})
	p.baseURL = fmt.Sprintf("http://127.0.0.1:%d", port)
	return p
}

// startReader runs the reader line, buffer source of the writer's queue to
// the given sink.
func (p *bufferedPipeline) startReader(t *testing.T, readerSink domain.SinkSpec) {
	t.Helper()
	readerSink.From = "outbox"
	_, err := p.core.UpsertLine(context.Background(), domain.LineSpec{
		Name: "reader",
		Source: domain.SourceSpec{
			Name: "outbox", Type: "buffer",
			Spec: map[string]any{
				"driver": "sqlite", "sqlite": map[string]any{},
				"queue": "outbox", "workers": float64(4),
				"retry_initial": "20ms", "retry_max": "100ms",
			},
		},
		Sinks: []domain.SinkSpec{readerSink},
	})
	require.NoError(t, err)
}

func (p *bufferedPipeline) postLogs(t *testing.T, logs *logspb.LogsData) int {
	t.Helper()
	body, err := proto.Marshal(logs)
	require.NoError(t, err)
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Post(p.baseURL+"/v1/logs", "application/x-protobuf", bytes.NewReader(body))
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// Behind a buffer, the client gets 200 once its request is stored, also
// while the reader's sink fails; the records arrive once the sink works
// again.
func TestBufferAcceptsWhileTheSinkFails(t *testing.T) {
	t.Parallel()

	p := newBufferedPipeline(t, domain.SinkSpec{
		Name: "flaky", Type: captureType,
		Spec: map[string]any{"fail_first": float64(3)},
	})

	require.Equal(t, http.StatusOK, p.postLogs(t, request("shop", rec{"r1", "A"})))
	require.Equal(t, http.StatusOK, p.postLogs(t, request("shop", rec{"r2", "B"})))

	flaky := p.sinks.sink(t, "flaky")
	require.Eventually(
		t,
		func() bool { return len(arrived(flaky.received())) == 2 },
		10*time.Second,
		10*time.Millisecond,
	)
	assert.ElementsMatch(t, []string{"shop/e2e/r1", "shop/e2e/r2"}, arrived(flaky.received()))
}

// What the reader's sink rejects for good is dropped from the queue, never to
// be delivered again: after the refusal, a record posted later is all the
// reader delivers, and the rejected one stays gone.
func TestBufferDropsWhatTheSinkRejects(t *testing.T) {
	t.Parallel()

	p := newBufferedPipeline(t, domain.SinkSpec{
		Name: "refusing", Type: captureType, Spec: map[string]any{"fail": "permanent"},
	})

	require.Equal(t, http.StatusOK, p.postLogs(t, request("shop", rec{"r1", "A"})))
	refusing := p.sinks.sink(t, "refusing")
	require.Eventually(t, func() bool { return refusing.attempts.Load() == 1 },
		10*time.Second, 10*time.Millisecond, "the reader attempted the record")

	// A working reader on the same queue takes over; what was rejected
	// before is not delivered again.
	p.startReader(t, captureSinkSpec("out", "outbox"))
	require.Equal(t, http.StatusOK, p.postLogs(t, request("shop", rec{"r2", "A"})))

	out := p.sinks.sink(t, "out")
	require.Eventually(t, func() bool { return len(arrived(out.received())) == 1 },
		10*time.Second, 10*time.Millisecond)
	assert.Equal(t, []string{"shop/e2e/r2"}, arrived(out.received()),
		"the rejected record is dropped, only the later one is delivered")
}

// A suspended writer accepts nothing; the reader delivers what the queue
// still holds.
func TestSuspendedWriterStopsTheFlow(t *testing.T) {
	t.Parallel()

	p := newBufferedPipeline(t, captureSinkSpec("out", "outbox"))
	require.Equal(t, http.StatusOK, p.postLogs(t, request("shop", rec{"r1", "A"})))
	out := p.sinks.sink(t, "out")
	require.Eventually(t, func() bool { return len(arrived(out.received())) == 1 }, 10*time.Second, 10*time.Millisecond)

	writer, err := p.core.GetLine(t.Context(), "writer")
	require.NoError(t, err)
	writer.Suspended = true
	_, err = p.core.UpsertLine(t.Context(), *writer)
	require.NoError(t, err)

	code := p.postLogs(t, request("shop", rec{"r2", "A"}))
	assert.NotEqual(t, http.StatusOK, code,
		"a suspended line opens no port; the client cannot connect and gets no 200")
	// No answer means no event entered the writer, so nothing new can arrive.
	assert.Len(t, arrived(out.received()), 1, "nothing new arrives while the writer is suspended")
}

// A queue at max_bytes with overflow reject refuses further events: the
// client gets a retryable answer, and everything stored before is delivered
// once a reader drains the queue.
func TestBufferRejectsWhenFull(t *testing.T) {
	t.Parallel()

	p := newBufferedWriter(t, map[string]any{"max_bytes": float64(2048), "overflow": "reject"})

	var stored []string
	full := false
	for i := 1; i <= 128 && !full; i++ {
		id := fmt.Sprintf("r%03d", i)
		switch code := p.postLogs(t, request("shop", rec{id, "A"})); code {
		case http.StatusOK:
			stored = append(stored, "shop/e2e/"+id)
		case http.StatusServiceUnavailable:
			full = true
		default:
			t.Fatalf("post %d answered %d, want 200 or 503", i, code)
		}
	}
	require.True(t, full, "the queue refuses once max_bytes is reached")
	require.NotEmpty(t, stored)

	p.startReader(t, captureSinkSpec("out", "outbox"))
	out := p.sinks.sink(t, "out")
	require.Eventually(t, func() bool {
		return len(arrived(out.received())) == len(stored)
	}, 10*time.Second, 10*time.Millisecond, "everything stored is delivered")
	assert.ElementsMatch(t, stored, arrived(out.received()))
}

// A queue at max_bytes with overflow drop_oldest keeps taking events and
// gives up its oldest instead: the queue holds the newest suffix of the
// posts, which the reader delivers.
func TestBufferDropsTheOldestWhenFull(t *testing.T) {
	t.Parallel()

	const maxBytes = 2048
	p := newBufferedWriter(t, map[string]any{"max_bytes": float64(maxBytes), "overflow": "drop_oldest"})

	// Every request has the same shape, so its message needs the same number
	// of bytes: the queue ends up holding the newest floor(max_bytes/size)
	// posts of all.
	const posts = 128
	var one []byte
	ids := make([]string, 0, posts)
	for i := 1; i <= posts; i++ {
		id := fmt.Sprintf("r%03d", i)
		logs := request("shop", rec{id, "A"})
		if one == nil {
			var err error
			one, err = proto.Marshal(logs)
			require.NoError(t, err)
		}
		require.Equal(t, http.StatusOK, p.postLogs(t, logs),
			"the client is never refused; the queue gives up the oldest instead")
		ids = append(ids, id)
	}

	kept := min(maxBytes/len(one), posts)
	require.Less(t, kept, posts, "the queue gave up the oldest posts")

	p.startReader(t, captureSinkSpec("out", "outbox"))
	out := p.sinks.sink(t, "out")
	want := make([]string, 0, kept)
	for _, id := range ids[posts-kept:] {
		want = append(want, "shop/e2e/"+id)
	}
	require.Eventually(t, func() bool {
		return len(arrived(out.received())) == kept
	}, 10*time.Second, 10*time.Millisecond, "the newest posts are delivered")
	assert.ElementsMatch(t, want, arrived(out.received()))
}
