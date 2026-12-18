// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package catalog lists the sources, stages and sinks with their drivers and
// the Go structs of their options, and turns those structs into the
// component reference: a JSON Schema and the field tables of every component
// and driver (ADR 0023).
package catalog

import (
	"maps"
	"slices"

	brokerdrivers "github.com/go-tram/tram/internal/adapters/broker/drivers"
	bufferdrivers "github.com/go-tram/tram/internal/adapters/buffer/drivers"
	cryptodrivers "github.com/go-tram/tram/internal/adapters/crypto/drivers"
	objectstoragedrivers "github.com/go-tram/tram/internal/adapters/objectstorage/drivers"
	sinkbroker "github.com/go-tram/tram/internal/adapters/sink/broker"
	sinkbuffer "github.com/go-tram/tram/internal/adapters/sink/buffer"
	"github.com/go-tram/tram/internal/adapters/sink/debug"
	sinknoop "github.com/go-tram/tram/internal/adapters/sink/noop"
	sinkobjectstorage "github.com/go-tram/tram/internal/adapters/sink/objectstorage"
	sinkotlp "github.com/go-tram/tram/internal/adapters/sink/otlp"
	sourcebroker "github.com/go-tram/tram/internal/adapters/source/broker"
	sourcebuffer "github.com/go-tram/tram/internal/adapters/source/buffer"
	"github.com/go-tram/tram/internal/adapters/source/generator"
	sourceotlp "github.com/go-tram/tram/internal/adapters/source/otlp"
	"github.com/go-tram/tram/internal/adapters/stage/batch"
	"github.com/go-tram/tram/internal/adapters/stage/decryption"
	"github.com/go-tram/tram/internal/adapters/stage/delay"
	"github.com/go-tram/tram/internal/adapters/stage/encryption"
	"github.com/go-tram/tram/internal/adapters/stage/filter"
	filterdrivers "github.com/go-tram/tram/internal/adapters/stage/filter/drivers"
	stagenoop "github.com/go-tram/tram/internal/adapters/stage/noop"
	"github.com/go-tram/tram/internal/adapters/stage/sequence"
	"github.com/go-tram/tram/internal/adapters/stage/sequencecheck"
	"github.com/go-tram/tram/internal/adapters/stage/transform"
	transformdrivers "github.com/go-tram/tram/internal/adapters/stage/transform/drivers"
	"github.com/go-tram/tram/internal/adapters/stage/validation"
	validationdrivers "github.com/go-tram/tram/internal/adapters/stage/validation/drivers"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap"
	valuemapdrivers "github.com/go-tram/tram/internal/adapters/stage/valuemap/drivers"
	"github.com/go-tram/tram/internal/core/domain"
)

// Component is a source, stage or sink.
type Component struct {
	Kind domain.NodeKind
	Type string
	// Description is the first sentence of its documentation.
	Description string
	// Spec is a value of the struct its spec is parsed into.
	Spec any
	// DriverSpecs are, by driver name, a value of the struct of each
	// driver's options; nil for a component without drivers.
	DriverSpecs map[string]any
}

// Drivers are the names of the component's drivers, sorted.
func (c Component) Drivers() []string {
	if c.DriverSpecs == nil {
		return nil
	}
	return slices.Sorted(maps.Keys(c.DriverSpecs))
}

// Components lists every component, in the order of COMPONENTS.md.
// TestComponentsMatchTheFactories in cmd/tram fails when a type or driver
// is missing in its factory.
func Components() []Component {
	return []Component{
		{domain.KindSource, sourceotlp.Type, "Receives OTLP over HTTP, gRPC or both", sourceotlp.Spec{}, nil},
		{
			domain.KindSource, sourcebroker.Type, "Receives OTLP data from a message broker",
			sourcebroker.Spec{}, brokerdrivers.SubscriberSpecs(),
		},
		{
			domain.KindSource, sourcebuffer.Type, "Reads the queue a buffer sink of the same instance writes",
			sourcebuffer.Spec{}, bufferdrivers.Specs(),
		},
		{
			domain.KindSource, generator.Type,
			"Emits an empty event at a fixed interval, for testing how a line is wired", generator.Spec{}, nil,
		},
		{
			domain.KindStage, validation.Type, "Checks each event as a whole and passes, drops or rejects it",
			validation.Spec{}, validationdrivers.Specs(),
		},
		{
			domain.KindStage, filter.Type, "Keeps only the records that match its rules",
			filter.Spec{}, filterdrivers.Specs(),
		},
		{
			domain.KindStage, transform.Type, "Changes the attributes of records, scopes and resources",
			transform.Spec{}, transformdrivers.Specs(),
		},
		{
			domain.KindStage, valuemap.Type, "Sets an attribute to the value a table maps another attribute to",
			valuemap.Spec{}, valuemapdrivers.Specs(),
		},
		{
			domain.KindStage,
			encryption.Type,
			"Encrypts the listed fields of log records, spans and data points into one attribute",
			encryption.Spec{},
			cryptodrivers.Specs(),
		},
		{
			domain.KindStage, decryption.Type, "Decrypts what the encryption stage encrypted",
			decryption.Spec{}, cryptodrivers.Specs(),
		},
		{
			domain.KindStage, sequence.Type,
			"Numbers the events per key and epoch, so losses, duplicates and reordering can be detected",
			sequence.Spec{}, nil,
		},
		{
			domain.KindStage, sequencecheck.Type,
			"Checks the numbers of the sequence stage for lost, duplicated and reordered events",
			sequencecheck.Spec{}, nil,
		},
		{domain.KindStage, batch.Type, "Merges events that arrive concurrently into one event", batch.Spec{}, nil},
		{domain.KindStage, delay.Type, "Holds every event back for a fixed duration", delay.Spec{}, nil},
		{domain.KindStage, stagenoop.Type, "Passes events on unchanged", stagenoop.Spec{}, nil},
		{domain.KindSink, sinkotlp.Type, "Sends OTLP over HTTP to an OTLP endpoint", sinkotlp.Spec{}, nil},
		{
			domain.KindSink,
			sinkobjectstorage.Type,
			"Writes OTLP signal groups as objects to object storage such as S3",
			sinkobjectstorage.Spec{},
			objectstoragedrivers.Specs(),
		},
		{
			domain.KindSink, sinkbroker.Type, "Sends OTLP data to a message broker",
			sinkbroker.Spec{}, brokerdrivers.PublisherSpecs(),
		},
		{
			domain.KindSink, sinkbuffer.Type, "Stores every event durably in a queue on the instance's disk",
			sinkbuffer.Spec{}, bufferdrivers.Specs(),
		},
		{domain.KindSink, debug.Type, "Writes every event to the log", debug.Spec{}, nil},
		{domain.KindSink, sinknoop.Type, "Drops every event", sinknoop.Spec{}, nil},
	}
}
