// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

type Spec struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Spec is the component specific configuration. It is passed through
	// unchanged, so numbers, booleans and nested objects keep their types.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Spec *runtime.RawExtension `json:"spec,omitempty"`
	// Metrics turns groups of the component's own metrics on or off, by the
	// group's name; groups left out keep the component's default.
	// +optional
	Metrics map[string]bool `json:"metrics,omitempty"`
}

type ReceiverSpec struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// Spec is the component specific configuration. It is passed through
	// unchanged, so numbers, booleans and nested objects keep their types.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:Type=object
	Spec *runtime.RawExtension `json:"spec,omitempty"`
	From string                `json:"from"`
	// Metrics turns groups of the component's own metrics on or off, by the
	// group's name; groups left out keep the component's default.
	// +optional
	Metrics map[string]bool `json:"metrics,omitempty"`
}

// DepotReference refers to a Depot in the namespace of the Line.
type DepotReference struct {
	// Name of the Depot.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=51
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
}

type LineSpec struct {
	// DepotRefs are the Depots that run the line.
	// +optional
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	DepotRefs []DepotReference `json:"depotRefs,omitempty"`

	Source Spec           `json:"source"`
	Stages []ReceiverSpec `json:"stages,omitempty"`
	Sinks  []ReceiverSpec `json:"sinks"`
	// Metrics chooses the node metrics the line records, what the core
	// measures around every node; unset fields keep their defaults. The
	// metrics of a component are chosen at the component.
	// +optional
	Metrics *MetricsSpec `json:"metrics,omitempty"`

	// Suspended keeps the line defined but does not run its source: no
	// ports are opened and no consumers are attached. Used to pause a
	// line, e.g. the writer of a buffer while its queue is drained.
	// +optional
	// +kubebuilder:default=false
	Suspended *bool `json:"suspended,omitempty"`
}

type MetricsSpec struct {
	// Records covers tram.node.records and tram.node.records.out.
	// +optional
	Records *NodeMetricsSpec `json:"records,omitempty"`
	// Duration covers tram.node.duration.
	// +optional
	Duration *NodeMetricsSpec `json:"duration,omitempty"`
	// RequestSize covers tram.source.request.size. Defaults to true.
	// +optional
	RequestSize *bool `json:"request_size,omitempty"`
	// Bytes covers tram.node.bytes, the size of the OTLP data a node
	// received. Sinks default to true, sources and stages to false.
	// +optional
	Bytes *NodeMetricsSpec `json:"bytes,omitempty"`
	// Labels are added to every metric of the line, e.g. the tenant it
	// belongs to. Names are letters, digits and underscores, do
	// not start with a digit or __, and are not one of TRAM's own labels.
	// +optional
	// +kubebuilder:validation:MaxProperties=16
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.matches('^[a-zA-Z_][a-zA-Z0-9_]*$') && !k.startsWith('__'))",message="label names are letters, digits and underscores, and do not start with a digit or __"
	// +kubebuilder:validation:XValidation:rule="self.all(k, !(k in ['line', 'node', 'kind', 'signal', 'outcome', 'encoding', 'body', 'op']))",message="line, node, kind, signal, outcome, encoding, body and op are set by TRAM"
	// +kubebuilder:validation:XValidation:rule="self.all(k, self[k].size() <= 256)",message="label values are at most 256 characters"
	Labels map[string]string `json:"labels,omitempty"`
}

// NodeMetricsSpec enables a metric per kind of node.
type NodeMetricsSpec struct {
	// Defaults to true.
	// +optional
	Source *bool `json:"source,omitempty"`
	// Defaults to false.
	// +optional
	Stages *bool `json:"stages,omitempty"`
	// Defaults to true.
	// +optional
	Sinks *bool `json:"sinks,omitempty"`
}

// ConditionAccepted is the condition type of a Line's depot entry that
// tells whether the referenced Depot exists.
const ConditionAccepted = "Accepted"

// ConditionStorageAvailable is the condition type of a Line's depot entry
// that tells whether the Depot's instances have the storage the Line's
// buffer sink or source needs. Without it, the Line does not run there.
const ConditionStorageAvailable = "StorageAvailable"

type LineStatus struct {
	// Mounted tells whether an instance loaded the line: it is built and
	// runs, or it is suspended. False if it could not be built, e.g. because
	// a secret is missing, or if the instance cannot run it, e.g. a line
	// with a buffer on a Depot without storage.
	// +optional
	// +kubebuilder:default=false
	Mounted bool `json:"mounted"`
	// Depots reports, per entry of spec.depotRefs, whether the Depot
	// accepts the Line.
	// +optional
	// +listType=map
	// +listMapKey=name
	Depots []LineDepotStatus `json:"depots,omitempty"`
}

// LineDepotStatus is the status of a Line on one of its Depots.
type LineDepotStatus struct {
	// Name of the Depot.
	Name string `json:"name"`
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +genclient
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Mounted",type=boolean,JSONPath=`.status.mounted`
// +kubebuilder:printcolumn:name="Suspended",type=boolean,JSONPath=`.spec.suspended`,description="The source does not run; no ports are opened and no consumers are attached"
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

type Line struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   LineSpec   `json:"spec,omitempty"`
	Status LineStatus `json:"status,omitempty"`
}

// LineList is a list of Line resources.
// +kubebuilder:object:root=true
type LineList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Line `json:"items"`
}

//nolint:gochecknoinits // Registers the types with SchemeBuilder, as Kubebuilder expects.
func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Line{}, &LineList{})
		return nil
	})
}
