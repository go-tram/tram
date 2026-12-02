// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package celentry_test

import (
	"testing"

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
