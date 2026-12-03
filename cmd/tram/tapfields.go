// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package main

import (
	"encoding/hex"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	metricspb "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// podField is the field for the pod an event came from; it is not part of
// the event.
const podField = "pod"

// The roots of fields: the item, a log record, metric or span, and its
// resource and scope.
const (
	rootRecord   = "record"
	rootMetric   = "metric"
	rootSpan     = "span"
	rootResource = "resource"
	rootScope    = "scope"
)

// tapFieldPattern matches fields named like the variables of CEL
// expressions in TRAM: record.body, record.attributes["http.route"],
// resource.attributes["service.name"], scope.name, span.name, metric.name.
var tapFieldPattern = regexp.MustCompile(`^(record|metric|span|resource|scope)\.([a-z_]+)(?:\["(.*)"\])?$`)

// tapFieldRoot is the message of the fields of a root.
func tapFieldRoot(root string) protoreflect.MessageDescriptor {
	switch root {
	case rootRecord:
		return (&logspb.LogRecord{}).ProtoReflect().Descriptor()
	case rootMetric:
		return (&metricspb.Metric{}).ProtoReflect().Descriptor()
	case rootSpan:
		return (&tracepb.Span{}).ProtoReflect().Descriptor()
	case rootResource:
		return (&resourcepb.Resource{}).ProtoReflect().Descriptor()
	default:
		return (&commonpb.InstrumentationScope{}).ProtoReflect().Descriptor()
	}
}

// tapField is a field --fields shows for each log record, metric or span.
type tapField struct {
	label  string
	root   string
	field  protoreflect.FieldDescriptor
	key    string
	hasKey bool
}

// tapItem is a log record, metric or span with its resource and scope.
type tapItem struct {
	root     string
	item     protoreflect.Message
	resource protoreflect.Message
	scope    protoreflect.Message
}

// parseTapFields parses the values of --fields: fields separated by commas,
// in one value or several.
func parseTapFields(values []string) ([]tapField, error) {
	var fields []tapField
	for _, v := range values {
		for _, path := range splitTapFields(v) {
			f, err := parseTapField(path)
			if err != nil {
				return nil, fmt.Errorf("invalid --fields: %w", err)
			}
			fields = append(fields, f)
		}
	}
	labelTapFields(fields)
	return fields, nil
}

// splitTapFields splits at the commas outside of the quoted attribute keys.
func splitTapFields(s string) []string {
	var out []string
	quoted := false
	start := 0
	for i, r := range s {
		switch {
		case r == '"':
			quoted = !quoted
		case r == ',' && !quoted:
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	out = append(out, s[start:])
	paths := out[:0]
	for _, p := range out {
		if p = strings.TrimSpace(p); p != "" {
			paths = append(paths, p)
		}
	}
	return paths
}

func parseTapField(path string) (tapField, error) {
	if path == podField {
		return tapField{root: podField}, nil
	}
	m := tapFieldPattern.FindStringSubmatch(path)
	if m == nil {
		return tapField{}, fmt.Errorf("%q is no field; name fields like record.body, "+
			`record.attributes["http.route"] or resource.attributes["service.name"]`, path)
	}
	root, name := m[1], m[2]
	f := tapField{root: root, key: m[3], hasKey: strings.Contains(path, "[")}
	f.field = tapFieldRoot(root).Fields().ByName(protoreflect.Name(name))
	if f.field == nil {
		return tapField{}, fmt.Errorf("%s has no field %s", root, name)
	}
	keyValue := (&commonpb.KeyValue{}).ProtoReflect().Descriptor().FullName()
	attrs := f.field.IsList() && f.field.Message() != nil && f.field.Message().FullName() == keyValue
	switch {
	case attrs && !f.hasKey:
		return tapField{}, fmt.Errorf(`%s.%s needs a key, e.g. %s.%s["service.name"]`, root, name, root, name)
	case !attrs && f.hasKey:
		return tapField{}, fmt.Errorf("%s.%s has no keys", root, name)
	case !attrs && f.field.IsList():
		return tapField{}, fmt.Errorf("%s.%s is a list; --output json shows it", root, name)
	}
	return f, nil
}

// labelTapFields names the fields shortly: the attribute key or the field
// name, with the root in front where two would read the same.
func labelTapFields(fields []tapField) {
	short := make([]string, len(fields))
	count := map[string]int{}
	for i, f := range fields {
		switch {
		case f.root == podField:
			short[i] = podField
		case f.hasKey:
			short[i] = f.key
		case f.root == rootResource || f.root == rootScope:
			short[i] = f.root + "." + string(f.field.Name())
		default:
			short[i] = string(f.field.Name())
		}
		count[short[i]]++
	}
	for i := range fields {
		fields[i].label = short[i]
		if count[short[i]] > 1 && !strings.HasPrefix(short[i], fields[i].root+".") {
			fields[i].label = fields[i].root + "." + short[i]
		}
	}
}

// tapLine is the fields of an item as label=value pairs, leaving out empty
// values. It is false if none of the fields applies to the item, e.g. only
// span fields for a log record.
func tapLine(fields []tapField, pod string, it tapItem) (string, bool) {
	var b strings.Builder
	applies := false
	for _, f := range fields {
		v, ok := f.value(pod, it)
		if !ok {
			continue
		}
		applies = true
		if v == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(f.label + "=" + logfmtValue(v))
	}
	return b.String(), applies
}

func logfmtValue(v string) string {
	if strings.ContainsAny(v, " \t\r\n\"=") {
		return strconv.Quote(v)
	}
	return v
}

// value is the field of an item, false if it does not apply to it.
func (f tapField) value(pod string, it tapItem) (string, bool) {
	var msg protoreflect.Message
	switch f.root {
	case podField:
		return pod, true
	case rootResource:
		msg = it.resource
	case rootScope:
		msg = it.scope
	case it.root:
		msg = it.item
	default:
		return "", false
	}
	if msg == nil || !msg.IsValid() {
		return "", true
	}
	v := msg.Get(f.field)
	if f.hasKey {
		list := v.List()
		for i := range list.Len() {
			kv, ok := list.Get(i).Message().Interface().(*commonpb.KeyValue)
			if ok && kv.GetKey() == f.key {
				return value(kv.GetValue()), true
			}
		}
		return "", true
	}
	return fieldText(f.field, v), true
}

func fieldText(fd protoreflect.FieldDescriptor, v protoreflect.Value) string {
	kind := fd.Kind()
	if kind == protoreflect.BytesKind {
		return hex.EncodeToString(v.Bytes())
	}
	if kind == protoreflect.EnumKind {
		ev := fd.Enum().Values().ByNumber(v.Enum())
		if ev == nil {
			return strconv.Itoa(int(v.Enum()))
		}
		// SEVERITY_NUMBER_INFO reads INFO, SPAN_KIND_SERVER reads SERVER.
		return strings.TrimPrefix(string(ev.Name()), upperSnake(string(fd.Enum().Name()))+"_")
	}
	if kind != protoreflect.MessageKind && kind != protoreflect.GroupKind {
		return fmt.Sprint(v.Interface())
	}
	m := v.Message()
	if !m.IsValid() {
		return ""
	}
	switch x := m.Interface().(type) {
	case *commonpb.AnyValue:
		return value(x)
	case *tracepb.Status:
		code := strings.TrimPrefix(x.GetCode().String(), "STATUS_CODE_")
		return strings.TrimSpace(code + " " + x.GetMessage())
	default:
		data, err := protojson.Marshal(m.Interface())
		if err != nil {
			return ""
		}
		return string(data)
	}
}

// upperSnake turns SeverityNumber into SEVERITY_NUMBER.
func upperSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if i > 0 && unicode.IsUpper(r) {
			b.WriteByte('_')
		}
		b.WriteRune(unicode.ToUpper(r))
	}
	return b.String()
}
