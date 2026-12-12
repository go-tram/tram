// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sealed

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
)

// ErrInvalidUTF8 is a string value that is not valid UTF-8, which JSON
// cannot hold; protobuf refuses such strings as well.
var ErrInvalidUTF8 = errors.New("string is not valid UTF-8")

// The OTLP JSON encoding of AnyValue and KeyValue, written directly: it is
// the protobuf JSON mapping (lowerCamelCase names, 64-bit integers as
// strings, bytes as standard base64, non-finite doubles as strings), which
// protojson writes as well, at a fraction of the cost of its reflection.

func appendKeyValue(b []byte, kv *commonpb.KeyValue) ([]byte, error) {
	b = append(b, `{"key":`...)
	b, err := appendString(b, kv.GetKey())
	if err != nil {
		return nil, err
	}
	if kv.GetValue() != nil {
		b = append(b, `,"value":`...)
		if b, err = appendAnyValue(b, kv.GetValue()); err != nil {
			return nil, err
		}
	}
	return append(b, '}'), nil
}

func appendAnyValue(b []byte, v *commonpb.AnyValue) ([]byte, error) {
	var err error
	switch value := v.GetValue().(type) {
	case *commonpb.AnyValue_StringValue:
		b = append(b, `{"stringValue":`...)
		b, err = appendString(b, value.StringValue)
	case *commonpb.AnyValue_BoolValue:
		b = append(b, `{"boolValue":`...)
		b = strconv.AppendBool(b, value.BoolValue)
	case *commonpb.AnyValue_IntValue:
		b = append(b, `{"intValue":"`...)
		b = strconv.AppendInt(b, value.IntValue, decimal)
		b = append(b, '"')
	case *commonpb.AnyValue_DoubleValue:
		b = append(b, `{"doubleValue":`...)
		b = appendDouble(b, value.DoubleValue)
	case *commonpb.AnyValue_BytesValue:
		b = append(b, `{"bytesValue":"`...)
		b = base64.StdEncoding.AppendEncode(b, value.BytesValue)
		b = append(b, '"')
	case *commonpb.AnyValue_ArrayValue:
		b = append(b, `{"arrayValue":`...)
		b, err = appendValues(b, value.ArrayValue.GetValues(), appendAnyValue)
	case *commonpb.AnyValue_KvlistValue:
		b = append(b, `{"kvlistValue":`...)
		b, err = appendValues(b, value.KvlistValue.GetValues(), appendKeyValue)
	default:
		// An AnyValue without a value.
		b = append(b, '{')
	}
	if err != nil {
		return nil, err
	}
	return append(b, '}'), nil
}

// appendValues appends {"values": [...]}, the message of arrayValue and
// kvlistValue; an empty list is {}, as protojson omits empty fields.
func appendValues[T any](b []byte, items []T, appendItem func([]byte, T) ([]byte, error)) ([]byte, error) {
	b = append(b, '{')
	if len(items) > 0 {
		b = append(b, `"values":[`...)
		for i, item := range items {
			if i > 0 {
				b = append(b, ',')
			}
			var err error
			if b, err = appendItem(b, item); err != nil {
				return nil, err
			}
		}
		b = append(b, ']')
	}
	return append(b, '}'), nil
}

func appendDouble(b []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(b, `"NaN"`...)
	case math.IsInf(f, 1):
		return append(b, `"Infinity"`...)
	case math.IsInf(f, -1):
		return append(b, `"-Infinity"`...)
	}
	return strconv.AppendFloat(b, f, 'g', -1, float64Bits)
}

const (
	hexDigits = "0123456789abcdef"
	// firstPrintable is the first byte JSON allows in a string unescaped.
	firstPrintable = 0x20
	decimal        = 10
	int64Bits      = 64
	float64Bits    = 64
	// escapeHeadroom is the room an escaped string starts with beyond the
	// part read before its first escape.
	escapeHeadroom = 16
)

// appendString appends s as a JSON string.
func appendString(b []byte, s string) ([]byte, error) {
	if !utf8.ValidString(s) {
		return nil, ErrInvalidUTF8
	}
	b = append(b, '"')
	start := 0
	for i := range len(s) {
		c := s[i]
		if c >= firstPrintable && c != '"' && c != '\\' {
			continue
		}
		b = append(b, s[start:i]...)
		switch c {
		case '"', '\\':
			b = append(b, '\\', c)
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		default:
			b = append(b, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
		}
		start = i + 1
	}
	b = append(b, s[start:]...)
	return append(b, '"'), nil
}

// maxDepth is the nesting of values a bundle may have, the recursion limit
// protobuf applies when it reads a message.
const maxDepth = 10000

// errSyntax is JSON that is not a bundle in the OTLP JSON encoding.
var errSyntax = errors.New("invalid OTLP JSON")

// decoder reads the OTLP JSON of a bundle. It accepts what OTLP JSON
// allows besides the form appendAnyValue writes: 64-bit integers as
// numbers, doubles as strings, and bytes in base64 with or without padding
// or in its URL alphabet. It refuses unknown and repeated fields.
type decoder struct {
	data  []byte
	pos   int
	depth int
}

func (d *decoder) fail(what string) error {
	return fmt.Errorf("%w: %s at offset %d", errSyntax, what, d.pos)
}

func (d *decoder) skipSpace() {
	for d.pos < len(d.data) {
		switch d.data[d.pos] {
		case ' ', '\t', '\n', '\r':
			d.pos++
		default:
			return
		}
	}
}

// peek returns the next byte after white space, or 0 at the end.
func (d *decoder) peek() byte {
	d.skipSpace()
	if d.pos < len(d.data) {
		return d.data[d.pos]
	}
	return 0
}

func (d *decoder) consume(c byte) error {
	if d.peek() != c {
		return d.fail("expected " + strconv.QuoteRune(rune(c)))
	}
	d.pos++
	return nil
}

// object reads an object and calls field for each of its keys, with the
// position at the value; field must read the value.
func (d *decoder) object(field func(key string) error) error {
	if err := d.consume('{'); err != nil {
		return err
	}
	if d.peek() == '}' {
		d.pos++
		return nil
	}
	for {
		key, err := d.string()
		if err != nil {
			return err
		}
		if err = d.consume(':'); err != nil {
			return err
		}
		if err = field(key); err != nil {
			return err
		}
		switch d.peek() {
		case ',':
			d.pos++
		case '}':
			d.pos++
			return nil
		default:
			return d.fail("expected ',' or '}'")
		}
	}
}

// array reads an array and calls item for each of its values.
func (d *decoder) array(item func() error) error {
	if err := d.consume('['); err != nil {
		return err
	}
	if d.peek() == ']' {
		d.pos++
		return nil
	}
	for {
		if err := item(); err != nil {
			return err
		}
		switch d.peek() {
		case ',':
			d.pos++
		case ']':
			d.pos++
			return nil
		default:
			return d.fail("expected ',' or ']'")
		}
	}
}

func (d *decoder) string() (string, error) {
	if err := d.consume('"'); err != nil {
		return "", err
	}
	start := d.pos
	for d.pos < len(d.data) {
		c := d.data[d.pos]
		switch {
		case c == '"':
			s := d.data[start:d.pos]
			d.pos++
			if !utf8.Valid(s) {
				return "", ErrInvalidUTF8
			}
			return string(s), nil
		case c == '\\':
			return d.escapedString(start)
		case c < firstPrintable:
			return "", d.fail("control character in string")
		}
		d.pos++
	}
	return "", d.fail("unterminated string")
}

// escapedString continues string at the first escape.
func (d *decoder) escapedString(start int) (string, error) {
	out := append(make([]byte, 0, d.pos-start+escapeHeadroom), d.data[start:d.pos]...)
	for d.pos < len(d.data) {
		c := d.data[d.pos]
		switch {
		case c == '"':
			d.pos++
			if !utf8.Valid(out) {
				return "", ErrInvalidUTF8
			}
			return string(out), nil
		case c < firstPrintable:
			return "", d.fail("control character in string")
		case c != '\\':
			out = append(out, c)
			d.pos++
			continue
		}
		if d.pos+1 >= len(d.data) {
			break
		}
		escape := d.data[d.pos+1]
		d.pos += 2
		switch escape {
		case '"', '\\', '/':
			out = append(out, escape)
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			r, err := d.unicodeEscape()
			if err != nil {
				return "", err
			}
			out = utf8.AppendRune(out, r)
		default:
			return "", d.fail("invalid escape")
		}
	}
	return "", d.fail("unterminated string")
}

// unicodeEscape reads the digits of a \u escape, and a second one that
// completes a surrogate pair; a lone surrogate reads as U+FFFD.
func (d *decoder) unicodeEscape() (rune, error) {
	r, ok := d.hex4()
	if !ok {
		return 0, d.fail("invalid \\u escape")
	}
	if !utf16.IsSurrogate(r) {
		return r, nil
	}
	if d.pos+1 < len(d.data) && d.data[d.pos] == '\\' && d.data[d.pos+1] == 'u' {
		d.pos += 2
		low, valid := d.hex4()
		if !valid {
			return 0, d.fail("invalid \\u escape")
		}
		if pair := utf16.DecodeRune(r, low); pair != utf8.RuneError {
			return pair, nil
		}
		d.pos -= 6
	}
	return utf8.RuneError, nil
}

func (d *decoder) hex4() (rune, bool) {
	if d.pos+4 > len(d.data) {
		return 0, false
	}
	v, err := strconv.ParseUint(string(d.data[d.pos:d.pos+4]), 16, 16)
	if err != nil {
		return 0, false
	}
	d.pos += 4
	return rune(v), true
}

// number reads a JSON number and returns its text.
func (d *decoder) number() (string, error) {
	d.skipSpace()
	start := d.pos
	if d.pos < len(d.data) && d.data[d.pos] == '-' {
		d.pos++
	}
	digits := d.digits()
	if digits == 0 || (digits > 1 && d.data[d.pos-digits] == '0') {
		return "", d.fail("invalid number")
	}
	if d.pos < len(d.data) && d.data[d.pos] == '.' {
		d.pos++
		if d.digits() == 0 {
			return "", d.fail("invalid number")
		}
	}
	if d.pos < len(d.data) && (d.data[d.pos] == 'e' || d.data[d.pos] == 'E') {
		d.pos++
		if d.pos < len(d.data) && (d.data[d.pos] == '+' || d.data[d.pos] == '-') {
			d.pos++
		}
		if d.digits() == 0 {
			return "", d.fail("invalid number")
		}
	}
	return string(d.data[start:d.pos]), nil
}

func (d *decoder) digits() int {
	n := 0
	for d.pos < len(d.data) && d.data[d.pos] >= '0' && d.data[d.pos] <= '9' {
		d.pos++
		n++
	}
	return n
}

func (d *decoder) literal(word string) bool {
	if d.peek() != word[0] || !bytes.HasPrefix(d.data[d.pos:], []byte(word)) {
		return false
	}
	d.pos += len(word)
	return true
}

// numberText reads a number, or a string that holds one.
func (d *decoder) numberText() (string, error) {
	if d.peek() == '"' {
		return d.string()
	}
	return d.number()
}

func (d *decoder) int64() (int64, error) {
	text, err := d.numberText()
	if err != nil {
		return 0, err
	}
	v, err := strconv.ParseInt(text, decimal, int64Bits)
	if err != nil {
		return 0, d.fail("invalid intValue")
	}
	return v, nil
}

func (d *decoder) double() (float64, error) {
	quoted := d.peek() == '"'
	text, err := d.numberText()
	if err != nil {
		return 0, err
	}
	if quoted {
		switch text {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
		// A quoted number must be a JSON number as well.
		inner := decoder{data: []byte(text)}
		if _, err = inner.number(); err != nil || inner.pos != len(text) {
			return 0, d.fail("invalid doubleValue")
		}
	}
	v, err := strconv.ParseFloat(text, float64Bits)
	if err != nil {
		return 0, d.fail("invalid doubleValue")
	}
	return v, nil
}

func (d *decoder) bytesValue() ([]byte, error) {
	text, err := d.string()
	if err != nil {
		return nil, err
	}
	enc := base64.StdEncoding
	if strings.ContainsAny(text, "-_") {
		enc = base64.URLEncoding
	}
	if len(text)%4 != 0 {
		enc = enc.WithPadding(base64.NoPadding)
	}
	v, err := enc.DecodeString(text)
	if err != nil {
		return nil, d.fail("invalid bytesValue")
	}
	return v, nil
}

func (d *decoder) keyValue() (*commonpb.KeyValue, error) {
	kv := &commonpb.KeyValue{}
	var seenKey, seenValue bool
	err := d.object(func(field string) error {
		var err error
		switch {
		case field == "key" && !seenKey:
			seenKey = true
			kv.Key, err = d.string()
		case field == "value" && !seenValue:
			seenValue = true
			kv.Value, err = d.anyValue()
		default:
			err = d.fail("unexpected field " + strconv.Quote(field))
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return kv, nil
}

func (d *decoder) anyValue() (*commonpb.AnyValue, error) {
	if d.depth++; d.depth > maxDepth {
		return nil, d.fail("values nested too deep")
	}
	defer func() { d.depth-- }()
	v := &commonpb.AnyValue{}
	err := d.object(func(field string) error {
		if v.Value != nil {
			return d.fail("more than one value")
		}
		return d.anyValueField(v, field)
	})
	if err != nil {
		return nil, err
	}
	return v, nil
}

func (d *decoder) anyValueField(v *commonpb.AnyValue, field string) error {
	switch field {
	case "stringValue":
		s, err := d.string()
		v.Value = &commonpb.AnyValue_StringValue{StringValue: s}
		return err
	case "boolValue":
		switch {
		case d.literal("true"):
			v.Value = &commonpb.AnyValue_BoolValue{BoolValue: true}
		case d.literal("false"):
			v.Value = &commonpb.AnyValue_BoolValue{}
		default:
			return d.fail("invalid boolValue")
		}
		return nil
	case "intValue":
		i, err := d.int64()
		v.Value = &commonpb.AnyValue_IntValue{IntValue: i}
		return err
	case "doubleValue":
		f, err := d.double()
		v.Value = &commonpb.AnyValue_DoubleValue{DoubleValue: f}
		return err
	case "bytesValue":
		b, err := d.bytesValue()
		v.Value = &commonpb.AnyValue_BytesValue{BytesValue: b}
		return err
	case "arrayValue":
		list := &commonpb.ArrayValue{}
		v.Value = &commonpb.AnyValue_ArrayValue{ArrayValue: list}
		return d.valuesField(func() error {
			item, err := d.anyValue()
			list.Values = append(list.Values, item)
			return err
		})
	case "kvlistValue":
		list := &commonpb.KeyValueList{}
		v.Value = &commonpb.AnyValue_KvlistValue{KvlistValue: list}
		return d.valuesField(func() error {
			item, err := d.keyValue()
			list.Values = append(list.Values, item)
			return err
		})
	default:
		return d.fail("unexpected field " + strconv.Quote(field))
	}
}

// valuesField reads {"values": [...]}, the message of arrayValue and
// kvlistValue.
func (d *decoder) valuesField(item func() error) error {
	seen := false
	return d.object(func(field string) error {
		if field != "values" || seen {
			return d.fail("unexpected field " + strconv.Quote(field))
		}
		seen = true
		return d.array(item)
	})
}

// bundle reads a whole bundle.
func (d *decoder) bundle() (Bundle, error) {
	var b Bundle
	var seenBody, seenAttributes bool
	err := d.object(func(field string) error {
		switch {
		case field == "body" && !seenBody:
			seenBody = true
			var err error
			b.Body, err = d.anyValue()
			return err
		case field == "attributes" && !seenAttributes:
			seenAttributes = true
			return d.array(func() error {
				kv, err := d.keyValue()
				b.Attributes = append(b.Attributes, kv)
				return err
			})
		default:
			return d.fail("unexpected field " + strconv.Quote(field))
		}
	})
	if err != nil {
		return Bundle{}, err
	}
	if d.skipSpace(); d.pos != len(d.data) {
		return Bundle{}, d.fail("data after the bundle")
	}
	return b, nil
}
