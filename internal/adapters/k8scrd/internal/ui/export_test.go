// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package ui

import (
	"net/http"
	"strings"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// ProxyAllows tells whether the proxy's allowlist of ADR 0021 allows verb on
// the resource named plural.
func ProxyAllows(plural, verb string) bool {
	res, ok := proxied[plural]
	return ok && res.verbs[verb]
}

const CSRFHeader = csrfHeader

// ProxyUser returns the identity of a request that carries the headers of
// the proxy in front, oauth2-proxy, as the UI reads them.
func ProxyUser(r *http.Request) (string, []string, bool) {
	id, err := new(Server).identify(r)
	if err != nil {
		return "", nil, false
	}
	return id.User, id.Groups, id.Impersonate
}

// CountsOf adds up the counters of stream in a Prometheus text exposition,
// by node and counter.
func CountsOf(text, stream string) (map[string]map[string]float64, error) {
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(text))
	if err != nil {
		return nil, err
	}
	nodes := map[string]*nodeCounts{}
	addCounts(nodes, families, stream)
	out := map[string]map[string]float64{}
	for node, c := range nodes {
		out[node] = map[string]float64{}
		for name, p := range map[string]*float64{"in": c.In, "out": c.Out, "events": c.Events, "failed": c.Failed} {
			if p != nil {
				out[node][name] = *p
			}
		}
	}
	return out, nil
}
