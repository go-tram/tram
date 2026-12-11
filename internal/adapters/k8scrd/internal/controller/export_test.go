// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package controller

import (
	"context"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
)

// ReplaceRefs replaces the secret references in value with replace's result
// for their name and key, and config map selectors with "configmaps:" and the
// selector.
func ReplaceRefs(value any, replace func(name, key string) any) (any, bool, error) {
	return replaceRefs(value, func(r ref) (any, error) {
		if r.configMaps != nil {
			return "configmaps:" + r.configMaps.key(), nil
		}
		return replace(r.secret.name, r.secret.key), nil
	})
}

// ConfigMapSelectors returns the config map selectors of a Line resource as
// strings.
func ConfigMapSelectors(line *tramv1.Line) []string {
	var out []string
	for _, s := range configMapSelectors(line) {
		out = append(out, s.String())
	}
	return out
}

// LinesSelecting returns the names of the lines in namespace that select a
// config map with any of the label sets.
func (r *LineReconciler) LinesSelecting(
	ctx context.Context,
	namespace string,
	labelSets ...map[string]string,
) []string {
	var names []string
	for _, req := range r.linesSelecting(ctx, namespace, labelSets...) {
		names = append(names, req.Name)
	}
	return names
}

const ConfigMapIndex = configMapIndex

func ConfigMapIndexValues(line *tramv1.Line) []string {
	if len(configMapSelectors(line)) == 0 {
		return nil
	}
	return []string{configMapIndexValue}
}

func SecretNames(line *tramv1.Line) []string {
	return secretNames(line)
}
