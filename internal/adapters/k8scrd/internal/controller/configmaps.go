// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	tramv1 "github.com/go-tram/tram/internal/adapters/k8scrd/api/v1"
)

// configMapIndex indexes Stream resources that select config maps.
const configMapIndex = "spec.configMapSelectors"

// configMapIndexValue is the index value of every stream that selects config
// maps; which ones it selects needs its selectors.
const configMapIndexValue = "true"

var (
	// ErrInvalidConfigMapSelector is a selector that resolving cannot fix by
	// retrying.
	ErrInvalidConfigMapSelector = errors.New("invalid config map selector")
	// ErrConfigMapNotFound may go away once a config map matching the selector
	// is created.
	ErrConfigMapNotFound = errors.New("no config map matches the selector")
	// ErrConfigMapConflict is a key with different values in two selected
	// config maps. It goes away once one of them is changed.
	ErrConfigMapConflict = errors.New("config maps disagree")
)

// Ways to merge a key that several selected config maps hold.
const (
	// mergeUnique allows a key in several config maps only with the same
	// value, the default.
	mergeUnique = "unique"
	// mergeUnion collects the values of every key into a sorted list without
	// duplicates, even of a key only one config map holds. It suits tables
	// whose values are lists, like the table of a value map stage that maps
	// one tenant to several routers, one config map per link.
	mergeUnion = "union"
)

// configMapSelector selects the config maps whose data, merged, is the value
// of a reference.
type configMapSelector struct {
	labels.Selector

	union bool
}

// key identifies the selector and its merge, for the tables resolved once
// per stream.
func (s *configMapSelector) key() string {
	if s.union {
		return mergeUnion + ":" + s.String()
	}
	return s.String()
}

// configMapSelectorOf parses a label selector like the selector of a
// deployment, matchLabels and matchExpressions, and the merge next to it, nil
// if there is none.
func configMapSelectorOf(value, merge any) (*configMapSelector, error) {
	union := false
	switch merge {
	case nil, mergeUnique:
	case mergeUnion:
		union = true
	default:
		return nil, fmt.Errorf("%w: merge must be %q or %q, not %v",
			ErrInvalidConfigMapSelector, mergeUnique, mergeUnion, merge)
	}
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, invalidSelector(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var selector metav1.LabelSelector
	if err = decoder.Decode(&selector); err != nil {
		return nil, invalidSelector(err)
	}
	// An empty selector would merge every config map of the namespace.
	if len(selector.MatchLabels) == 0 && len(selector.MatchExpressions) == 0 {
		return nil, fmt.Errorf("%w: needs matchLabels or matchExpressions", ErrInvalidConfigMapSelector)
	}
	parsed, err := metav1.LabelSelectorAsSelector(&selector)
	if err != nil {
		return nil, invalidSelector(err)
	}
	return &configMapSelector{Selector: parsed, union: union}, nil
}

// resolveConfigMaps merges the data of the config maps in namespace that
// selector matches. A key may be in several of them only with the same value,
// unless the selector merges them into a union.
func resolveConfigMaps(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	selector *configMapSelector,
) (map[string]any, error) {
	var list corev1.ConfigMapList
	err := reader.List(ctx, &list, client.InNamespace(namespace),
		client.MatchingLabelsSelector{Selector: selector.Selector})
	if err != nil {
		return nil, fmt.Errorf("list config maps %s: %w", selector, err)
	}
	if len(list.Items) == 0 {
		return nil, fmt.Errorf("%w: %s in %s", ErrConfigMapNotFound, selector, namespace)
	}

	// Sorted, so a conflict names the same config maps every time.
	slices.SortFunc(list.Items, func(a, b corev1.ConfigMap) int { return strings.Compare(a.Name, b.Name) })
	if selector.union {
		return unionOf(list.Items), nil
	}
	size := 0
	for _, cm := range list.Items {
		size += len(cm.Data)
	}
	merged := make(map[string]any, size)
	from := make(map[string]string, size)
	for _, cm := range list.Items {
		for key, value := range cm.Data {
			if existing, ok := merged[key]; ok && existing != value {
				return nil, fmt.Errorf("%w: key %s is %q in %s and %q in %s",
					ErrConfigMapConflict, key, existing, from[key], value, cm.Name)
			}
			merged[key] = value
			from[key] = cm.Name
		}
	}
	return merged, nil
}

// unionOf collects the values of every key of the config maps into a sorted
// list without duplicates.
func unionOf(configMaps []corev1.ConfigMap) map[string]any {
	values := map[string][]string{}
	for _, cm := range configMaps {
		for key, value := range cm.Data {
			values[key] = append(values[key], value)
		}
	}
	merged := make(map[string]any, len(values))
	for key, list := range values {
		slices.Sort(list)
		list = slices.Compact(list)
		items := make([]any, len(list))
		for i, v := range list {
			items[i] = v
		}
		merged[key] = items
	}
	return merged
}

// configMapSelectors returns the config map selectors of a Stream resource.
func configMapSelectors(stream *tramv1.Stream) []*configMapSelector {
	var selectors []*configMapSelector
	for _, r := range streamRefs(stream) {
		if r.configMaps != nil {
			selectors = append(selectors, r.configMaps)
		}
	}
	return selectors
}

// streamsSelecting returns the Stream resources in the namespace of the config
// maps with any of the label sets, so a config map that is created, changed,
// deleted, or no longer matches after a label change updates their streams.
func (r *StreamReconciler) streamsSelecting(
	ctx context.Context,
	namespace string,
	labelSets ...map[string]string,
) []reconcile.Request {
	var streams tramv1.StreamList
	if err := r.List(ctx, &streams,
		client.InNamespace(namespace),
		client.MatchingFields{configMapIndex: configMapIndexValue}); err != nil {
		logf.FromContext(ctx).Error(err, "Could not list streams selecting config maps", "namespace", namespace)
		return nil
	}
	var requests []reconcile.Request
	for _, s := range streams.Items {
		if selectsAny(configMapSelectors(&s), labelSets) {
			requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&s)})
		}
	}
	return requests
}

func selectsAny(selectors []*configMapSelector, labelSets []map[string]string) bool {
	for _, selector := range selectors {
		for _, set := range labelSets {
			if selector.Matches(labels.Set(set)) {
				return true
			}
		}
	}
	return false
}

func invalidSelector(err error) error {
	return fmt.Errorf("%w: %w", ErrInvalidConfigMapSelector, err)
}
