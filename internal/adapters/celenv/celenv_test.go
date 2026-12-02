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
	program, err := env.Program(ast)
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

func TestNewKeepsTheOptionsOfTheCaller(t *testing.T) {
	t.Parallel()
	env, err := celenv.New(cel.Variable("partition", cel.IntType))
	require.NoError(t, err)
	_, issues := env.Compile("partition + 1")
	require.NoError(t, issues.Err())
	_, issues = env.Compile("record")
	require.Error(t, issues.Err(), "only the declared variables exist")
}
