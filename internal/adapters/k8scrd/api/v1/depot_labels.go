// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package v1

import "strings"

// DepotLabelPrefix prefixes the labels that assign a Line to Depots. The
// dispatcher owns every label with this prefix: it derives them from
// spec.depotRefs and removes the others.
const DepotLabelPrefix = "depot.tram.io/"

// DepotLabel returns the label key that assigns a Line to the Depot
// depot. Its value is empty; a Depot selects the key's existence.
func DepotLabel(depot string) string {
	return DepotLabelPrefix + depot
}

// WithDepotLabels returns a copy of labels with exactly one depot label per
// reference in refs: depot labels that no reference names are dropped, all
// other labels are kept. labels is not modified.
func WithDepotLabels(labels map[string]string, refs []DepotReference) map[string]string {
	out := make(map[string]string, len(labels)+len(refs))
	for key, value := range labels {
		if !strings.HasPrefix(key, DepotLabelPrefix) {
			out[key] = value
		}
	}
	for _, ref := range refs {
		out[DepotLabel(ref.Name)] = ""
	}
	return out
}

// RefersToDepot tells whether the Line's spec.depotRefs name depot.
func (s *Line) RefersToDepot(depot string) bool {
	for _, ref := range s.Spec.DepotRefs {
		if ref.Name == depot {
			return true
		}
	}
	return false
}
