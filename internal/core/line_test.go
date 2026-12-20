// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package core_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/core/domain"
)

// Hot swapping: an update that keeps the source replaces only the stages and
// sinks, while the source keeps running.

func TestHotSwapRoutesEventsToTheNewSinks(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), lineSpec(1, sink("old", "fake")))
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	_, err = c.UpsertLine(t.Context(), lineSpec(1, sink("new", "fake")))
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, 1, reg.sourceCount(), "the running source is kept")
	assert.Equal(t, 1, reg.receivedBy("old"), "the old sink got only the event before the swap")
	assert.Equal(t, 2, reg.receivedBy("new"), "the new sink gets every event after the swap")
	assert.Equal(t, []string{"old"}, reg.stoppedNames(), "only the replaced sink is stopped")
}

func TestHotSwapRoutesEventsThroughNewStagesToEveryBranch(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), lineSpec(1, sink("old", "fake")))
	require.NoError(t, err)

	update := lineSpec(1,
		domain.SinkSpec{Name: "a", Type: "fake", From: "forward"},
		domain.SinkSpec{Name: "b", Type: "fake", From: "forward"},
		sink("direct", "fake"),
	)
	update.Stages = []domain.StageSpec{{Name: "forward", Type: forwardingType, From: "source"}}
	_, err = c.UpsertLine(t.Context(), update)
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, 1, reg.sourceCount())
	for _, name := range []string{"a", "b", "direct"} {
		assert.Equal(t, 1, reg.receivedBy(name), "sink %s", name)
	}
	assert.Zero(t, reg.receivedBy("old"))
}

func TestFailedHotSwapKeepsDeliveringToTheOldSinks(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), lineSpec(1, sink("old", "fake")))
	require.NoError(t, err)

	_, err = c.UpsertLine(t.Context(), lineSpec(1, sink("new", "fake"), sink("broken", brokenType)))
	require.ErrorIs(t, err, domain.ErrLineBuildFailed)
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, 1, reg.sourceCount(), "the source is kept")
	assert.Equal(t, 1, reg.receivedBy("old"), "events still reach the old sink")
	assert.Zero(t, reg.receivedBy("new"), "the sink of the failed update never gets an event")
	assert.Equal(t, []string{"new"}, reg.stoppedNames(), "the sink built for the failed update is stopped")
}

// The swapped line keeps the source's lifecycle: when the source crashes,
// the line is restarted with the stages and sinks of the update.
func TestHotSwappedLineIsRestartedWithTheNewSinks(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	c.SetRestartDelays(10*time.Millisecond, 50*time.Millisecond)
	_, err := c.UpsertLine(t.Context(), lineSpec(1, sink("old", "fake")))
	require.NoError(t, err)
	_, err = c.UpsertLine(t.Context(), lineSpec(1, sink("new", "fake")))
	require.NoError(t, err)

	close(reg.source(0).crash)
	require.Eventually(t, func() bool { return reg.sourceCount() == 2 }, 5*time.Second, 5*time.Millisecond)
	select {
	case <-reg.source(1).started:
	case <-time.After(5 * time.Second):
		t.Fatal("the restarted source did not run")
	}
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, 1, reg.receivedBy("new"), "the restarted line delivers to the sink of the update")
	assert.Zero(t, reg.receivedBy("old"))
}

func TestDeletingAHotSwappedLineStopsTheNewComponents(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), lineSpec(1, sink("old", "fake")))
	require.NoError(t, err)
	_, err = c.UpsertLine(t.Context(), lineSpec(1, sink("new", "fake")))
	require.NoError(t, err)

	require.NoError(t, c.DeleteLine(t.Context(), "line"))

	assert.Equal(t, []string{"old", "source", "new"}, reg.stoppedNames(),
		"every component is stopped once, the replaced sink at the swap")
}

// branching is a line with a forwarding stage and two sinks below it; b gets
// the spec given.
func branching(bSpec map[string]any) domain.LineSpec {
	spec := lineSpec(1,
		domain.SinkSpec{Name: "a", Type: "fake", From: "forward"},
		domain.SinkSpec{Name: "b", Type: "fake", From: "forward", Spec: bSpec},
	)
	spec.Stages = []domain.StageSpec{{Name: "forward", Type: forwardingType, From: "source"}}
	return spec
}

func countOf(names []string, name string) int {
	n := 0
	for _, got := range names {
		if got == name {
			n++
		}
	}
	return n
}

// A hot swap replaces only the nodes that changed; the others keep running
// and are rewired to the new ones.
func TestHotSwapReplacesOnlyTheChangedNodes(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(map[string]any{"v": float64(1)}))
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	_, err = c.UpsertLine(t.Context(), branching(map[string]any{"v": float64(2)}))
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	created := reg.createdNames()
	assert.Equal(t, 1, countOf(created, "forward"), "the unchanged stage keeps running")
	assert.Equal(t, 1, countOf(created, "a"), "the unchanged sink keeps running")
	assert.Equal(t, 2, countOf(created, "b"), "the changed sink is built again")
	assert.Equal(t, []string{"b"}, reg.stoppedNames(), "only the replaced sink is stopped")
	assert.Equal(t, 2, reg.receivedBy("a"))
	assert.Equal(t, 2, reg.receivedBy("b"), "the old b got the first event, the new b the second")
	assert.Zero(t, reg.late)
}

func TestHotSwapStopsOnlyTheRemovedNodes(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(nil))
	require.NoError(t, err)

	update := branching(nil)
	update.Sinks = update.Sinks[:1]
	_, err = c.UpsertLine(t.Context(), update)
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, []string{"source", "forward", "a", "b"}, reg.createdNames(), "nothing is built again")
	assert.Equal(t, []string{"b"}, reg.stoppedNames())
	assert.Equal(t, 1, reg.receivedBy("a"))
	assert.Zero(t, reg.receivedBy("b"))
}

// Components label their own metrics with the Line's labels when they are
// created: a change of the labels replaces every node.
func TestHotSwapReplacesEveryNodeWhenTheLabelsChange(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(nil))
	require.NoError(t, err)

	update := branching(nil)
	update.Metrics.Labels = map[string]string{"team": "audit"}
	_, err = c.UpsertLine(t.Context(), update)
	require.NoError(t, err)

	assert.Equal(t, 1, reg.sourceCount(), "the source keeps running")
	assert.ElementsMatch(t, []string{"forward", "a", "b"}, reg.stoppedNames())
}

// The node metrics are recorded around the nodes by the core: switching one
// keeps every component running.
func TestHotSwapKeepsEveryNodeWhenANodeMetricChanges(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(nil))
	require.NoError(t, err)

	update := branching(nil)
	on := true
	update.Metrics.Duration.Stages = &on
	_, err = c.UpsertLine(t.Context(), update)
	require.NoError(t, err)
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Empty(t, reg.stoppedNames())
	assert.Equal(t, 1, reg.receivedBy("a"))
	assert.Equal(t, 1, reg.receivedBy("b"))
}

// A failed hot swap stops only what it built; the nodes it would have kept
// keep running in the old line.
func TestFailedHotSwapKeepsTheUnchangedNodesRunning(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(nil))
	require.NoError(t, err)

	update := branching(map[string]any{"v": float64(2)})
	update.Sinks = append(update.Sinks, domain.SinkSpec{Name: "broken", Type: brokenType, From: "forward"})
	_, err = c.UpsertLine(t.Context(), update)
	require.ErrorIs(t, err, domain.ErrLineBuildFailed)
	require.NoError(t, deliver(t, reg, logs(1)))

	assert.Equal(t, []string{"b"}, reg.stoppedNames(), "only the b built for the failed update is stopped")
	assert.Equal(t, 1, reg.receivedBy("a"), "the old line still delivers")
	assert.Equal(t, 1, reg.receivedBy("b"), "to the old b")
	assert.Zero(t, reg.late)
}

// While a stage is rewired, events keep flowing: none fails, none is lost,
// and none reaches a sink after it was stopped.
func TestHotSwapLosesNoEventsWhileRewiring(t *testing.T) {
	t.Parallel()

	c, reg := newCore(t)
	_, err := c.UpsertLine(t.Context(), branching(map[string]any{"v": float64(0)}))
	require.NoError(t, err)

	const events = 2000
	done := make(chan error, 1)
	go func() {
		for range events {
			if deliverErr := deliver(t, reg, logs(1)); deliverErr != nil {
				done <- deliverErr
				return
			}
		}
		done <- nil
	}()
	for v := 1; v <= 20; v++ {
		_, err = c.UpsertLine(t.Context(), branching(map[string]any{"v": float64(v)}))
		require.NoError(t, err)
	}
	require.NoError(t, <-done)

	assert.Equal(t, events, reg.receivedBy("a"))
	assert.Equal(t, events, reg.receivedBy("b"), "every event reached one of the b sinks")
	assert.Zero(t, reg.late, "no event reached a stopped sink")
	assert.Equal(t, 1, countOf(reg.createdNames(), "forward"))
}
