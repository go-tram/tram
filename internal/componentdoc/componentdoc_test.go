// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package componentdoc_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/go-tram/tram/internal/componentdoc"
)

func TestParse(t *testing.T) {
	t.Parallel()

	markdown := "## Sinks\n\n### Broker Sink\n\n**Type:** `broker`\n\n**Configuration:**\n\n" +
		"| Field | Type | Required | Default | Description |\n|---|---|---|---|---|\n" +
		"| `driver` | string | Yes | - | The [broker](#x) |\n" +
		"| `max_pending` | int | No | `256` | Messages in flight, a \\| b |\n" +
		"| `local.key` | string | With `driver: local` | - | Key |\n\n" +
		"**NATS driver options (`nats`):**\n\n| Field | Type | Description |\n|---|---|---|\n| `url` | string | Server |\n\n" +
		"**CEL Expression Context:**\n\n| Expression | Variables |\n|---|---|\n| `logs` | record |\n\n" +
		"### Debug Sink\n\n**Type:** `debug`\n\n## Behavior\n\n| Field | Type |\n|---|---|\n| `x` | y |\n"
	got := componentdoc.Parse(markdown)

	assert.Equal(t, map[string]map[string]componentdoc.Component{"sink": {
		"broker": {
			Kind: "sink", Type: "broker",
			Fields: []componentdoc.Field{
				{Name: "driver", Type: "string", Required: "Yes", Description: "The broker"},
				{
					Name:        "max_pending",
					Type:        "int",
					Required:    "No",
					Default:     "256",
					Description: "Messages in flight, a | b",
				},
			},
			Drivers: map[string][]componentdoc.Field{
				"nats":  {{Name: "url", Type: "string", Description: "Server"}},
				"local": {{Name: "key", Type: "string", Required: "With `driver: local`", Description: "Key"}},
			},
		},
		"debug": {Kind: "sink", Type: "debug"},
	}}, got)
}
