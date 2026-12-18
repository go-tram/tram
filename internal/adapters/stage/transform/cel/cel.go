// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package cel is the CEL driver of the transform stage: a list of statements
// per signal, each changing one attribute, with the value and an optional
// condition as CEL expressions.
package cel

import (
	"errors"
	"fmt"
	"math"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/interpreter"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/celenv"
	"github.com/go-tram/tram/internal/adapters/stage/transform/statements"
	"github.com/go-tram/tram/internal/core/domain"
)

const Name = "cel"

// Spec is the options of the CEL driver, under `cel` in the transform spec:
// the statements per signal, run in order.
type Spec struct {
	// Statements for logs.
	Logs []Statement `json:"logs,omitempty"`
	// Statements for metrics, applied to their data points.
	Metrics []Statement `json:"metrics,omitempty"`
	// Statements for traces.
	Traces []Statement `json:"traces,omitempty"`
}

// Statement changes one attribute. Exactly one of Set, Delete, Rename and
// Truncate names the target path; Value, To and Length are their arguments.
type Statement struct {
	// Sets the attribute at this path to `value`: a string, bool, int, double or
	// bytes. Replaces an existing value.
	Set string `json:"set,omitempty"`
	// Removes the attribute at this path; a missing one is no error.
	Delete string `json:"delete,omitempty"`
	// Moves the value of the attribute at this path to the key `to` in the same
	// attributes, replacing a value there; a missing attribute is no error.
	Rename string `json:"rename,omitempty"`
	// Shortens the string value of the attribute at this path to `length`
	// characters; other types stay as they are.
	Truncate string `json:"truncate,omitempty"`

	// CEL expression whose result `set` sets.
	Value string `json:"value,omitempty"`
	// Key that `rename` moves the value to, in the same attributes.
	To string `json:"to,omitempty"`
	// Number of characters `truncate` keeps, at least 1.
	Length int `json:"length,omitempty"`
	// Boolean CEL expression; the statement only runs where it returns `true`.
	When string `json:"when,omitempty"`
}

var (
	ErrNoStatements      = errors.New("cel needs statements for at least one of logs, metrics and traces")
	ErrInvalidStatement  = errors.New("invalid statement")
	ErrEnvironment       = errors.New("failed to initialize the CEL environment")
	errValueNotSupported = errors.New("unsupported value type")
	errConditionNotABool = errors.New("condition did not return a bool")
)

type Driver struct{}

var _ statements.Driver = Driver{}

func New() Driver { return Driver{} }

func (Driver) Compile(opts map[string]any) (statements.Program, error) {
	spec, err := domain.ParseSpec(opts, new(Spec))
	if err != nil {
		return nil, err
	}
	if len(spec.Logs)+len(spec.Metrics)+len(spec.Traces) == 0 {
		return nil, ErrNoStatements
	}
	base, err := celenv.New()
	if err != nil {
		return nil, errors.Join(ErrEnvironment, err)
	}
	p := &program{}
	if p.logs, err = compileSignal(base, domain.SignalLogs, spec.Logs,
		cel.Variable("record", cel.ObjectType(celenv.LogRecordType))); err != nil {
		return nil, err
	}
	if p.metrics, err = compileSignal(base, domain.SignalMetrics, spec.Metrics,
		cel.Variable("metric", cel.ObjectType(celenv.MetricType)),
		cel.Variable("datapoint", cel.DynType)); err != nil {
		return nil, err
	}
	if p.traces, err = compileSignal(base, domain.SignalTraces, spec.Traces,
		cel.Variable("span", cel.ObjectType(celenv.SpanType))); err != nil {
		return nil, err
	}
	return p, nil
}

// compileSignal compiles the statements of one signal; the entry variables
// are those of the signal's entries.
func compileSignal(
	base *cel.Env,
	signal domain.Signal,
	specs []Statement,
	entryVars ...cel.EnvOption,
) (*signalProgram, error) {
	if len(specs) == 0 {
		return nil, nil //nolint:nilnil // A signal without statements has no program.
	}
	envs := map[statements.Context]*cel.Env{
		statements.ContextEntry: nil, statements.ContextScope: nil, statements.ContextResource: nil,
	}
	var err error
	resourceVar := cel.Variable("resource", cel.ObjectType(celenv.ResourceType))
	scopeVar := cel.Variable("scope", cel.ObjectType(celenv.ScopeType))
	if envs[statements.ContextResource], err = base.Extend(resourceVar); err != nil {
		return nil, errors.Join(ErrEnvironment, err)
	}
	if envs[statements.ContextScope], err = base.Extend(resourceVar, scopeVar); err != nil {
		return nil, errors.Join(ErrEnvironment, err)
	}
	if envs[statements.ContextEntry], err = base.Extend(
		append([]cel.EnvOption{resourceVar, scopeVar}, entryVars...)...); err != nil {
		return nil, errors.Join(ErrEnvironment, err)
	}

	sp := &signalProgram{}
	for i, spec := range specs {
		st, compileErr := compileStatement(envs, spec)
		if compileErr != nil {
			return nil, fmt.Errorf("%w %d of %s: %w", ErrInvalidStatement, i+1, signal, compileErr)
		}
		switch st.path.Context {
		case statements.ContextResource:
			sp.resource = append(sp.resource, st)
		case statements.ContextScope:
			sp.scope = append(sp.scope, st)
		case statements.ContextEntry:
			sp.entry = append(sp.entry, st)
		}
	}
	return sp, nil
}

type operation int

const (
	opSet operation = iota
	opDelete
	opRename
	opTruncate
)

type statement struct {
	op     operation
	path   statements.Path
	to     string
	length int
	value  cel.Program
	when   cel.Program
}

func compileStatement(envs map[statements.Context]*cel.Env, spec Statement) (*statement, error) {
	st := &statement{}
	var target string
	ops := 0
	for _, candidate := range []struct {
		op   operation
		path string
	}{{opSet, spec.Set}, {opDelete, spec.Delete}, {opRename, spec.Rename}, {opTruncate, spec.Truncate}} {
		if candidate.path != "" {
			st.op, target = candidate.op, candidate.path
			ops++
		}
	}
	if ops != 1 {
		return nil, errors.New("needs exactly one of set, delete, rename and truncate")
	}
	var err error
	if st.path, err = statements.ParsePath(target); err != nil {
		return nil, err
	}
	env := envs[st.path.Context]

	switch st.op {
	case opSet:
		if spec.Value == "" {
			return nil, errors.New("set needs a value")
		}
		if st.value, err = compileExpression(env, spec.Value, false); err != nil {
			return nil, fmt.Errorf("value: %w", err)
		}
	case opRename:
		if spec.To == "" {
			return nil, errors.New("rename needs to")
		}
		st.to = spec.To
	case opTruncate:
		if spec.Length < 1 {
			return nil, errors.New("truncate needs a length of at least 1")
		}
		st.length = spec.Length
	case opDelete:
	}
	if st.op != opSet && spec.Value != "" {
		return nil, errors.New("value is only for set")
	}
	if spec.When != "" {
		if st.when, err = compileExpression(env, spec.When, true); err != nil {
			return nil, fmt.Errorf("when: %w", err)
		}
	}
	return st, nil
}

func compileExpression(env *cel.Env, expression string, boolean bool) (cel.Program, error) {
	ast, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, issues.Err()
	}
	if boolean && ast.OutputType() != cel.BoolType && ast.OutputType() != cel.DynType {
		return nil, fmt.Errorf("must return a bool, not %s", ast.OutputType())
	}
	return env.Program(ast, celenv.ProgramOptions()...)
}

type program struct {
	logs, metrics, traces *signalProgram
}

func (p *program) Logs() statements.SignalProgram    { return orNil(p.logs) }
func (p *program) Metrics() statements.SignalProgram { return orNil(p.metrics) }
func (p *program) Traces() statements.SignalProgram  { return orNil(p.traces) }

// orNil keeps a nil *signalProgram from becoming a non-nil interface.
func orNil(sp *signalProgram) statements.SignalProgram {
	if sp == nil {
		return nil
	}
	return sp
}

// signalProgram holds the statements of one signal by context, each list in
// the order of the spec.
type signalProgram struct {
	resource, scope, entry []*statement
}

func (sp *signalProgram) Resource(resource *resourcepb.Resource, onError statements.OnError) statements.Action {
	if len(sp.resource) == 0 {
		return statements.Continue
	}
	return run(sp.resource, &activation{resource: resource}, &resource.Attributes, onError)
}

func (sp *signalProgram) Scope(
	resource *resourcepb.Resource,
	scope *commonpb.InstrumentationScope,
	onError statements.OnError,
) statements.Action {
	if len(sp.scope) == 0 {
		return statements.Continue
	}
	return run(sp.scope, &activation{resource: resource, scope: scope}, &scope.Attributes, onError)
}

func (sp *signalProgram) Entry(entry statements.Entry, onError statements.OnError) statements.Action {
	if len(sp.entry) == 0 {
		return statements.Continue
	}
	vars := &activation{
		resource: entry.Resource, scope: entry.Scope,
		record: entry.Record, metric: entry.Metric, dataPoint: entry.DataPoint, span: entry.Span,
	}
	return run(sp.entry, vars, entry.Attributes, onError)
}

// activation holds the variables of one evaluation. A struct costs one
// allocation per resource, scope or entry, a map several.
type activation struct {
	resource  *resourcepb.Resource
	scope     *commonpb.InstrumentationScope
	record    *logspb.LogRecord
	metric    *metricspb.Metric
	dataPoint proto.Message
	span      *tracepb.Span
}

var _ interpreter.Activation = (*activation)(nil)

func (a *activation) ResolveName(name string) (any, bool) {
	switch name {
	// A missing resource or scope is an empty message, as in the other CEL
	// expressions, so expressions can read their fields without checks.
	case "resource":
		if a.resource == nil {
			return &resourcepb.Resource{}, true
		}
		return a.resource, true
	case "scope":
		if a.scope == nil {
			return &commonpb.InstrumentationScope{}, true
		}
		return a.scope, true
	case "record":
		return a.record, a.record != nil
	case "metric":
		return a.metric, a.metric != nil
	case "datapoint":
		return a.dataPoint, a.dataPoint != nil
	case "span":
		return a.span, a.span != nil
	default:
		return nil, false
	}
}

func (a *activation) Parent() interpreter.Activation { return nil }

// run runs the statements of one context on the attributes. A failed
// statement asks onError; anything but Continue ends the run.
func run(
	list []*statement,
	vars *activation,
	attributes *[]*commonpb.KeyValue,
	onError statements.OnError,
) statements.Action {
	for _, st := range list {
		if err := st.apply(vars, attributes); err != nil {
			if action := onError(fmt.Errorf("%s: %w", st.path, err)); action != statements.Continue {
				return action
			}
		}
	}
	return statements.Continue
}

func (st *statement) apply(vars *activation, attributes *[]*commonpb.KeyValue) error {
	if st.when != nil {
		out, _, err := st.when.Eval(vars)
		if err != nil {
			return err
		}
		ok, isBool := out.(types.Bool)
		if !isBool {
			return errConditionNotABool
		}
		if !ok {
			return nil
		}
	}
	key := st.path.Key
	switch st.op {
	case opSet:
		out, _, err := st.value.Eval(vars)
		if err != nil {
			return err
		}
		value, err := anyValue(out)
		if err != nil {
			return err
		}
		statements.Set(attributes, key, value)
	case opDelete:
		statements.Delete(attributes, key)
	case opRename:
		statements.Rename(attributes, key, st.to)
	case opTruncate:
		statements.Truncate(attributes, key, st.length)
	}
	return nil
}

// anyValue converts the result of a value expression into an attribute
// value. Lists, maps and null are not supported; null is a failure rather
// than a deletion, so a missing attribute does not silently remove another.
func anyValue(v ref.Val) (*commonpb.AnyValue, error) {
	switch v := v.(type) {
	case types.String:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: string(v)}}, nil
	case types.Bool:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: bool(v)}}, nil
	case types.Int:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(v)}}, nil
	case types.Uint:
		if v > math.MaxInt64 {
			return nil, fmt.Errorf("%w: uint %d does not fit an int attribute", errValueNotSupported, uint64(v))
		}
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: int64(v)}}, nil
	case types.Double:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: float64(v)}}, nil
	case types.Bytes:
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte(v)}}, nil
	default:
		return nil, fmt.Errorf("%w: %s", errValueNotSupported, v.Type())
	}
}
