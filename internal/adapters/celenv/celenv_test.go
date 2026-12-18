// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package celenv_test

import (
	"testing"

	"cel.dev/cel-go/cel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"

	"github.com/go-tram/tram/internal/adapters/celenv"
)

func record() *logspb.LogRecord {
	return &logspb.LogRecord{SeverityText: "WARN", Attributes: []*commonpb.KeyValue{
		{Key: "service", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "Checkout-EU"}}},
		{Key: "replicas", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 3}}},
		{Key: "canary", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
		{Key: "ratio", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 0.5}}},
		{Key: "tags", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
			Values: []*commonpb.AnyValue{{Value: &commonpb.AnyValue_StringValue{StringValue: "a"}}},
		}}}},
	}}
}

func eval(t *testing.T, expression string) any {
	t.Helper()
	env, err := celenv.New(cel.Variable("record", cel.ObjectType(celenv.LogRecordType)))
	require.NoError(t, err)
	ast, issues := env.Compile(expression)
	require.NoError(t, issues.Err())
	program, err := env.Program(ast, celenv.ProgramOptions()...)
	require.NoError(t, err)
	out, _, err := program.Eval(map[string]any{"record": record()})
	require.NoError(t, err)
	return out.Value()
}

func TestFunctions(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		expression string
		want       any
	}{
		{name: "attr string", expression: "attr(record.attributes, 'service')", want: "Checkout-EU"},
		{name: "attr int", expression: "attr(record.attributes, 'replicas') + 1", want: int64(4)},
		{name: "attr bool", expression: "attr(record.attributes, 'canary')", want: true},
		{name: "attr double", expression: "attr(record.attributes, 'ratio') * 2.0", want: 1.0},
		{name: "attr missing is null", expression: "attr(record.attributes, 'nope') == null", want: true},
		{name: "attr array", expression: "attr(record.attributes, 'tags').array_value.values.size()", want: int64(1)},
		{name: "get_attr string", expression: "record.attributes.get_attr('service')", want: "Checkout-EU"},
		{name: "get_attr missing is empty", expression: "record.attributes.get_attr('nope')", want: ""},
		{name: "get_attr non-string is empty", expression: "record.attributes.get_attr('replicas')", want: ""},
		{name: "identifier valid", expression: "is_identifier('A_09-z')", want: true},
		{name: "identifier empty", expression: "is_identifier('')", want: false},
		{name: "identifier rejects punctuation", expression: "is_identifier('name.value')", want: false},
		{name: "identifier rejects non-ASCII", expression: "is_identifier('café')", want: false},
		{name: "uuid valid", expression: "is_uuid('01234567-89ab-cdef-0123-456789abcdef')", want: true},
		{name: "uuid rejects uppercase", expression: "is_uuid('01234567-89AB-cdef-0123-456789abcdef')", want: false},
		{name: "uuid rejects malformed", expression: "is_uuid('01234567-89ab-cdef-0123-456789abcde')", want: false},
		{
			name:       "string functions",
			expression: "attr(record.attributes, 'service').lowerAscii().split('-')[0]",
			want:       "checkout",
		},
		{name: "string functions on fields", expression: "record.severity_text.lowerAscii()", want: "warn"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, eval(t, tc.expression))
		})
	}
}

func TestProgramOptionsCompileAConstantPatternOnce(t *testing.T) {
	t.Parallel()
	env, err := celenv.New(cel.Variable("record", cel.ObjectType(celenv.LogRecordType)))
	require.NoError(t, err)

	valid, issues := env.Compile("record.attributes.get_attr('service').matches('^[A-Z][a-z]+-[A-Z]{2}$')")
	require.NoError(t, issues.Err())
	program, err := env.Program(valid, celenv.ProgramOptions()...)
	require.NoError(t, err)
	out, _, err := program.Eval(map[string]any{"record": record()})
	require.NoError(t, err)
	assert.Equal(t, true, out.Value())

	invalid, issues := env.Compile("record.attributes.get_attr('service').matches('[')")
	require.NoError(t, issues.Err(), "the pattern is a plain string to the type checker")
	_, err = env.Program(invalid, celenv.ProgramOptions()...)
	assert.Error(t, err, "the pattern is compiled with the program, not on every evaluation")
}

func TestCompileBool(t *testing.T) {
	t.Parallel()
	env, err := celenv.New()
	require.NoError(t, err)
	recordVar := cel.Variable("record", cel.ObjectType(celenv.LogRecordType))
	vars := map[string]any{"record": record()}

	program, err := celenv.CompileBool(env, "record.severity_text == 'WARN'", recordVar)
	require.NoError(t, err)
	ok, err := celenv.Bool(program, vars)
	require.NoError(t, err)
	assert.True(t, ok)

	_, err = celenv.CompileBool(env, "record.severity_text", recordVar)
	require.ErrorIs(t, err, celenv.ErrNotBool, "a string expression is no condition")

	_, err = celenv.CompileBool(env, "nope == 1", recordVar)
	require.Error(t, err)
	require.NotErrorIs(t, err, celenv.ErrNotBool, "an unknown variable fails to compile")

	program, err = celenv.CompileBool(env, "attr(record.attributes, 'service')", recordVar)
	require.NoError(t, err, "a dyn expression may return a bool")
	_, err = celenv.Bool(program, vars)
	assert.ErrorIs(t, err, celenv.ErrNotBool, "Bool checks what a dyn expression returned")
}

func TestCompileExtendsOnlyItsOwnEnvironment(t *testing.T) {
	t.Parallel()
	env, err := celenv.New()
	require.NoError(t, err)

	program, err := celenv.Compile(env, "record.severity_text",
		cel.Variable("record", cel.ObjectType(celenv.LogRecordType)))
	require.NoError(t, err)
	out, _, err := program.Eval(map[string]any{"record": record()})
	require.NoError(t, err)
	assert.Equal(t, "WARN", out.Value())

	_, err = celenv.Compile(env, "record.severity_text")
	assert.Error(t, err, "the variables of one expression do not leak into env")
}

func TestNewKeepsTheOptionsOfTheCaller(t *testing.T) {
	t.Parallel()
	env, err := celenv.New(cel.Variable("partition", cel.IntType))
	require.NoError(t, err)
	_, issues := env.Compile("partition + 1")
	require.NoError(t, issues.Err())
	_, issues = env.Compile("record")
	require.Error(t, issues.Err(), "only the declared variables exist")
}
