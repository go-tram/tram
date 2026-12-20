// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package e2e_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"

	"github.com/go-tram/tram/internal/core/domain"
)

// seqOf returns the epoch and number the sequence stage gave the records of
// events.
func seqOf(events []*domain.Event) ([]string, []int64) {
	var epochs []string
	var numbers []int64
	for _, e := range events {
		for _, rl := range e.Logs.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				for _, r := range sl.GetLogRecords() {
					epoch, number := seqAttrs(r.GetAttributes())
					epochs = append(epochs, epoch)
					numbers = append(numbers, number)
				}
			}
		}
	}
	return epochs, numbers
}

// seqAttrs returns the epoch and number among attributes.
func seqAttrs(attributes []*commonpb.KeyValue) (string, int64) {
	var epoch string
	var number int64
	for _, a := range attributes {
		switch a.GetKey() {
		case "tram.seq.epoch":
			epoch = a.GetValue().GetStringValue()
		case "tram.seq.number":
			number = a.GetValue().GetIntValue()
		}
	}
	return epoch, number
}

// Changing a sink below a sequence stage keeps the stage running: its
// epochs go on where they were.
func TestHotSwapOfASinkKeepsTheEpochsOfTheSequenceStage(t *testing.T) {
	t.Parallel()

	stages := []domain.StageSpec{{Name: "seq", Type: "sequence", From: "in", Spec: map[string]any{
		"key": map[string]any{"logs": "record.attributes.get_attr('customer')"},
	}}}
	sinks := func(tag string) []domain.SinkSpec {
		return []domain.SinkSpec{
			captureSinkSpec("kept", "seq"),
			{Name: "changed", Type: captureType, From: "seq", Spec: map[string]any{"tag": tag}},
		}
	}
	p := newPipeline(t, stages, sinks("v1"))
	send := func() {
		t.Helper()
		require.Equal(t, http.StatusOK, p.post(t, request("svc", rec{"1", "acme"}), 5*time.Second))
	}

	send()
	p.update(t, stages, sinks("v2"))
	send()

	var received []*domain.Event
	require.Eventually(t, func() bool {
		received = p.sinks.sink(t, "kept").received()
		return len(received) == 2
	}, 5*time.Second, 10*time.Millisecond)
	epochs, numbers := seqOf(received)
	require.Len(t, epochs, 2)
	assert.Equal(t, epochs[0], epochs[1], "the epoch goes on across the swap")
	assert.Equal(t, []int64{1, 2}, numbers)
	assert.Len(t, p.sinks.sink(t, "changed").received(), 1, "the new sink got the event after the swap")
}
