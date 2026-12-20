// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package catalog

import (
	"maps"
	"slices"

	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/sink"
	sinkbroker "github.com/go-tram/tram/internal/adapters/sink/broker"
	"github.com/go-tram/tram/internal/adapters/source"
	sourcebroker "github.com/go-tram/tram/internal/adapters/source/broker"
	"github.com/go-tram/tram/internal/adapters/stage"
	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/adapters/stage/sequencecheck"
	"github.com/go-tram/tram/internal/adapters/stage/transform"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap"
	"github.com/go-tram/tram/internal/core/domain"
)

// MetricGroup is a group of a component's own metrics, which the `metrics`
// field of its node turns on or off.
type MetricGroup struct {
	Name        string `json:"name"`
	Default     bool   `json:"default"`
	Description string `json:"description"`
	// Requires is the spec field the group needs, e.g. claim_check; empty
	// for groups the component always has.
	Requires string `json:"requires,omitempty"`
}

// groupDescriptions describes the metric groups by group name; the object
// storage groups are the same for every component that has them.
func groupDescriptions() map[string]string {
	return map[string]string{
		objectstorage.GroupOperations: "Object storage puts or gets by outcome",
		objectstorage.GroupDurations:  "Time the puts or gets took",
		objectstorage.GroupSizes:      "Bytes put or read",

		sequence.GroupNumbers: "Numbers given and burned, records left unnumbered",
		sequence.GroupMarkers: "Burn and close markers by outcome, markers waiting to be sent",
		sequence.GroupKeys:    "Keys counted, counters forgotten",

		sequencecheck.GroupOutcomes: "Numbers checked by outcome, records without a number",
		sequencecheck.GroupWaiting:  "Epochs tracked, numbers still awaited",

		transform.GroupFailures: "Statements that failed",

		valuemap.GroupLookups: "Lookup outcomes and values, counted per record",
		valuemap.GroupTables:  "Size, staleness, connection and updates of the table",
	}
}

// groupRequires is the spec field the groups of the component of kind and
// typ need; empty if they need none.
func groupRequires(kind domain.NodeKind, typ string) string {
	if (kind == domain.KindSource && typ == sourcebroker.Type) || (kind == domain.KindSink && typ == sinkbroker.Type) {
		return "claim_check"
	}
	return ""
}

// MetricGroups returns the metric groups of the component of kind and typ,
// with the defaults its factory checks them against, sorted by name; none
// for a component without metrics of its own.
func MetricGroups(kind domain.NodeKind, typ string) []MetricGroup {
	var defaults domain.MetricGroups
	switch kind {
	case domain.KindSource:
		defaults = source.MetricGroups(typ)
	case domain.KindStage:
		defaults = stage.MetricGroups(typ)
	case domain.KindSink:
		defaults = sink.MetricGroups(typ)
	}
	descriptions := groupDescriptions()
	out := make([]MetricGroup, 0, len(defaults))
	for _, name := range slices.Sorted(maps.Keys(defaults)) {
		out = append(out, MetricGroup{
			Name: name, Default: defaults[name], Description: descriptions[name],
			Requires: groupRequires(kind, typ),
		})
	}
	return out
}
