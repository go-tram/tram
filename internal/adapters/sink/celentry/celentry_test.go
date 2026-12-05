// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package celentry_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"

	"github.com/go-tram/tram/internal/adapters/sink/celentry"
)

// The routing expressions of the sinks have the functions every CEL
// expression in TRAM has; get_attr keeps working as before.
func TestSharedFunctions(t *testing.T) {
	t.Parallel()
	resource := &logspb.ResourceLogs{Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{{
		Key:   "tenant",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "ACME"}},
	}}}}
	scope := &logspb.ScopeLogs{}
	record := &logspb.LogRecord{Attributes: []*commonpb.KeyValue{{
		Key:   "replicas",
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: 3}},
	}}}
	cases := map[string]string{
		"'logs.' + resource.attributes.get_attr('tenant')":                        "logs.ACME",
		"'logs.' + attr(resource.attributes, 'tenant').lowerAscii()":              "logs.acme",
		"'logs.' + string(attr(record.attributes, 'replicas'))":                   "logs.3",
		"'logs.' + string(size(logs.resource_logs[0].scope_logs[0].log_records))": "logs.1",
	}
	for expression, want := range cases {
		t.Run(expression, func(t *testing.T) {
			t.Parallel()
			programs, err := celentry.Compile(celentry.Expressions{Logs: expression})
			require.NoError(t, err)
			got, err := celentry.LogKey(programs.Logs, celentry.String)(resource, scope, record)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func TestTimefmt(t *testing.T) {
	t.Parallel()

	captured := time.Date(2026, time.November, 22, 23, 30, 0, 0, time.FixedZone("west", -2*60*60))
	record := &logspb.LogRecord{TimeUnixNano: 1743645660000000000}
	cases := map[string]string{
		`timefmt("%Y/%m/%d/%H")`: "2026/11/23/01",
		`timefmt(timestamp("2025-04-03T02:01:00Z"), "%Y-%m-%d %H:%M")`: "2025-04-03 02:01",
		`timefmt(record.time_unix_nano, "%Y-%m-%dT%H:%M:%S")`:          "2025-04-03T02:01:00",
	}
	for expression, want := range cases {
		t.Run(expression, func(t *testing.T) {
			t.Parallel()
			programs, err := celentry.Compile(celentry.Expressions{Logs: expression})
			require.NoError(t, err)
			key := celentry.LogKey(programs.Logs, celentry.String, celentry.WithCapturedAt(captured))
			got, err := key(&logspb.ResourceLogs{}, &logspb.ScopeLogs{}, record)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}

	_, err := celentry.Compile(celentry.Expressions{Logs: `timefmt("not a timestamp", "%Y")`})
	require.ErrorIs(t, err, celentry.ErrInvalidLogsExpression)
}
