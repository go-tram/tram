// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package celenv is the CEL environment every CEL expression in TRAM starts
// from: the filter, transform and validation stages and the sinks that route
// by an expression. It knows the OTLP types and the same functions
// everywhere; each user adds the variables of its own expressions.
//
// The functions:
//
//   - attr(attributes, 'key'): the value of key in a list of attributes as
//     what it is, a string, bool, int, double or bytes, the AnyValue for
//     arrays and key-value lists, and null if the key is missing.
//   - attributes.get_attr('key'): the string value of key, "" if the key is
//     missing or not a string. Kept for the routing expressions of the sinks,
//     which need a string; attr is the general one.
//   - the string functions of CEL's strings extension, e.g. lowerAscii,
//     upperAscii, split, replace, substring, trim and indexOf.
//   - is_identifier(value): whether value contains only ASCII letters,
//     digits, underscores or hyphens, with at least one character.
//   - is_uuid(value): whether value is a lowercase, hyphenated UUID.
//
// Compile, CompileBool and Bool compile and evaluate the expressions of all
// users alike. Every program is created with ProgramOptions, so constant parts
// of an expression, e.g. the pattern of matches, are prepared once and not on
// every evaluation.
package celenv

import (
	"errors"
	"fmt"

	"cel.dev/cel-go/cel"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/common/types/traits"
	"cel.dev/cel-go/ext"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// The OTLP types of the variables.
const (
	LogsDataType    = "opentelemetry.proto.logs.v1.LogsData"
	MetricsDataType = "opentelemetry.proto.metrics.v1.MetricsData"
	TracesDataType  = "opentelemetry.proto.trace.v1.TracesData"
	ResourceType    = "opentelemetry.proto.resource.v1.Resource"
	ScopeType       = "opentelemetry.proto.common.v1.InstrumentationScope"
	LogRecordType   = "opentelemetry.proto.logs.v1.LogRecord"
	MetricType      = "opentelemetry.proto.metrics.v1.Metric"
	SpanType        = "opentelemetry.proto.trace.v1.Span"
	keyValueType    = "opentelemetry.proto.common.v1.KeyValue"
	uuidLength      = 36
	uuidHyphen1     = 8
	uuidHyphen2     = 13
	uuidHyphen3     = 18
	uuidHyphen4     = 23
)

var (
	errNotAttributes = errors.New("attr needs a list of attributes")
	errKeyNotString  = errors.New("attr needs a string key")

	// ErrNotBool is returned by CompileBool for an expression of another type
	// and by Bool for a dyn expression that returned something else.
	ErrNotBool = errors.New("CEL expression must return a bool")
)

// New returns the environment with the OTLP types and the functions, extended
// by opts, e.g. the variables of the caller's expressions.
func New(opts ...cel.EnvOption) (*cel.Env, error) {
	// The registry converts the attribute values attr cannot turn into a CEL
	// scalar, arrays and key-value lists, into CEL objects.
	registry, err := types.NewRegistry(&commonpb.AnyValue{})
	if err != nil {
		return nil, err
	}
	base := []cel.EnvOption{
		cel.TypeDescs(
			commonpb.File_opentelemetry_proto_common_v1_common_proto,
			resourcepb.File_opentelemetry_proto_resource_v1_resource_proto,
			logspb.File_opentelemetry_proto_logs_v1_logs_proto,
			metricspb.File_opentelemetry_proto_metrics_v1_metrics_proto,
			tracepb.File_opentelemetry_proto_trace_v1_trace_proto,
		),
		ext.Strings(),
		// The attributes are dyn, so the attributes of a data point, whose
		// type depends on the metric, work like those of records and spans.
		cel.Function("attr",
			cel.Overload("attr_dyn_string", []*cel.Type{cel.DynType, cel.StringType}, cel.DynType,
				cel.BinaryBinding(func(list, key ref.Val) ref.Val { return attr(registry, list, key) })),
		),
		cel.Function("get_attr",
			cel.MemberOverload("attributes_get_attr",
				[]*cel.Type{cel.ListType(cel.ObjectType(keyValueType)), cel.StringType}, cel.StringType,
				cel.BinaryBinding(getAttr)),
		),
		cel.Function("is_identifier",
			cel.Overload("is_identifier_string", []*cel.Type{cel.StringType}, cel.BoolType,
				cel.UnaryBinding(isIdentifier)),
		),
		cel.Function("is_uuid",
			cel.Overload("is_uuid_string", []*cel.Type{cel.StringType}, cel.BoolType,
				cel.UnaryBinding(isUUID)),
		),
	}
	return cel.NewEnv(append(base, opts...)...)
}

// ProgramOptions returns the options every program of the environment is
// created with. OptOptimize folds constants and compiles a constant pattern of
// matches once; without it, cel-go compiles the pattern on every evaluation.
func ProgramOptions() []cel.ProgramOption {
	return []cel.ProgramOption{cel.EvalOptions(cel.OptOptimize)}
}

// Compile compiles expression in env, extended by vars, into a program created
// with ProgramOptions.
func Compile(env *cel.Env, expression string, vars ...cel.EnvOption) (cel.Program, error) {
	program, _, err := compile(env, expression, vars)
	return program, err
}

// CompileBool compiles like Compile an expression that returns a bool. An
// expression whose type is only known at evaluation, dyn, e.g. attr(...),
// passes; Bool checks its result.
func CompileBool(env *cel.Env, expression string, vars ...cel.EnvOption) (cel.Program, error) {
	program, out, err := compile(env, expression, vars)
	if err != nil {
		return nil, err
	}
	if out != cel.BoolType && out != cel.DynType {
		return nil, fmt.Errorf("%w, not %s", ErrNotBool, out)
	}
	return program, nil
}

func compile(env *cel.Env, expression string, vars []cel.EnvOption) (cel.Program, *cel.Type, error) {
	if len(vars) > 0 {
		var err error
		if env, err = env.Extend(vars...); err != nil {
			return nil, nil, err
		}
	}
	ast, issues := env.Compile(expression)
	if issues != nil && issues.Err() != nil {
		return nil, nil, fmt.Errorf("failed to compile CEL expression: %w", issues.Err())
	}
	program, err := env.Program(ast, ProgramOptions()...)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to build CEL program: %w", err)
	}
	return program, ast.OutputType(), nil
}

// Bool evaluates program, compiled with CompileBool, with vars: a map of the
// variables or an activation.
func Bool(program cel.Program, vars any) (bool, error) {
	out, _, err := program.Eval(vars)
	if err != nil {
		return false, err
	}
	value, ok := out.Value().(bool)
	if !ok {
		return false, fmt.Errorf("%w, it returned %T", ErrNotBool, out.Value())
	}
	return value, nil
}

// lookup returns the value of key in list, nil if it is missing.
func lookup(list, key ref.Val) (*commonpb.AnyValue, bool, ref.Val) {
	lister, ok := list.(traits.Lister)
	if !ok {
		return nil, false, types.NewErr("%s", errNotAttributes.Error())
	}
	want, ok := key.(types.String)
	if !ok {
		return nil, false, types.NewErr("%s", errKeyNotString.Error())
	}
	for it := lister.Iterator(); it.HasNext() == types.True; {
		kv, isKV := it.Next().Value().(*commonpb.KeyValue)
		if isKV && kv.GetKey() == string(want) {
			return kv.GetValue(), true, nil
		}
	}
	return nil, false, nil
}

func attr(registry *types.Registry, list, key ref.Val) ref.Val {
	value, found, failure := lookup(list, key)
	if failure != nil {
		return failure
	}
	if !found {
		return types.NullValue
	}
	switch v := value.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		return types.String(v.StringValue)
	case *commonpb.AnyValue_BoolValue:
		return types.Bool(v.BoolValue)
	case *commonpb.AnyValue_IntValue:
		return types.Int(v.IntValue)
	case *commonpb.AnyValue_DoubleValue:
		return types.Double(v.DoubleValue)
	case *commonpb.AnyValue_BytesValue:
		return types.Bytes(v.BytesValue)
	default:
		return registry.NativeToValue(value)
	}
}

func getAttr(list, key ref.Val) ref.Val {
	value, _, failure := lookup(list, key)
	if failure != nil {
		return failure
	}
	return types.String(value.GetStringValue())
}

func isIdentifier(value ref.Val) ref.Val {
	str, ok := value.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(value)
	}
	if len(str) == 0 {
		return types.False
	}
	for i := range len(str) {
		c := str[i]
		if !isASCIIIdentifierByte(c) {
			return types.False
		}
	}
	return types.True
}

func isUUID(value ref.Val) ref.Val {
	str, ok := value.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(value)
	}
	if len(str) != uuidLength {
		return types.False
	}
	for i := range len(str) {
		c := str[i]
		switch i {
		case uuidHyphen1, uuidHyphen2, uuidHyphen3, uuidHyphen4:
			if c != '-' {
				return types.False
			}
		default:
			if !isLowerHexDigit(c) {
				return types.False
			}
		}
	}
	return types.True
}

func isASCIIIdentifierByte(c byte) bool {
	return ('A' <= c && c <= 'Z') || ('a' <= c && c <= 'z') ||
		('0' <= c && c <= '9') || c == '_' || c == '-'
}

func isLowerHexDigit(c byte) bool {
	return ('0' <= c && c <= '9') || ('a' <= c && c <= 'f')
}
