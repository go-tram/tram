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

	"github.com/go-tram/tram/internal/core/domain"
)

// A value_map stage whose table maps one key to several values fans the
// records out to every one of them, like the union-merged link tables of a
// Kubernetes line: the same record reaches both routers, with the target
// attribute of its own, and a key the table does not hold reaches none.
func TestValueMapFansOutToEveryValue(t *testing.T) {
	t.Parallel()

	table := map[string]any{"customer-a": []any{"router-1", "router-2"}}
	p := newPipeline(t,
		[]domain.StageSpec{
			{
				Name: "routers", Type: "value_map", From: "in",
				Spec: map[string]any{
					"source_attr": "customer", "target_attr": "router.id",
					"level": "record", "default": "unknown",
					"driver": "static",
					"static": map[string]any{"table": table},
				},
			},
			customerFilter("router-1", "routers", "record.attributes.get_attr('router.id') == 'router-1'"),
			customerFilter("router-2", "routers", "record.attributes.get_attr('router.id') == 'router-2'"),
		},
		[]domain.SinkSpec{captureSinkSpec("out-1", "router-1"), captureSinkSpec("out-2", "router-2")},
	)

	require.Equal(t, http.StatusOK,
		p.post(t, request("shop", rec{"x", "customer-a"}, rec{"y", "customer-b"}), 10*time.Second),
		"the request is delivered to the branches")

	out1, out2 := p.sinks.sink(t, "out-1"), p.sinks.sink(t, "out-2")
	require.Eventually(t, func() bool {
		return len(arrived(out1.received())) == 1 && len(arrived(out2.received())) == 1
	}, 10*time.Second, 10*time.Millisecond, "both routers receive the mapped record")
	assert.Equal(t, []string{"shop/e2e/x"}, arrived(out1.received()))
	assert.Equal(t, []string{"shop/e2e/x"}, arrived(out2.received()))
}
