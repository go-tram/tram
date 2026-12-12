// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sealed_test

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"log/slog"
	"math"
	"strings"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/crypto/local"
	"github.com/go-tram/tram/internal/adapters/crypto/sealed"
	"github.com/go-tram/tram/internal/ports"
)

func str(key, value string) *commonpb.KeyValue {
	return &commonpb.KeyValue{
		Key:   key,
		Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: value}},
	}
}

func TestParseFields(t *testing.T) {
	t.Parallel()
	fields, err := sealed.ParseFields(sealed.SignalLogs, "enc", []string{
		"body", `attributes["user.email"]`, `attributes['client.ip']`, ` attributes["x"] `,
	})
	require.NoError(t, err)
	assert.True(t, fields.Body)
	assert.Equal(t, map[string]struct{}{"user.email": {}, "client.ip": {}, "x": {}}, fields.Attributes)

	empty, err := sealed.ParseFields(sealed.SignalTraces, "enc", nil)
	require.NoError(t, err)
	assert.True(t, empty.Empty())
}

func TestParseFieldsRefuses(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		signal sealed.Signal
		fields []string
		want   error
	}{
		{"body of spans", sealed.SignalTraces, []string{"body"}, sealed.ErrBodyNotLogs},
		{"body of data points", sealed.SignalMetrics, []string{"body"}, sealed.ErrBodyNotLogs},
		{"bare key", sealed.SignalLogs, []string{"user.email"}, sealed.ErrInvalidField},
		{"resource attribute", sealed.SignalLogs, []string{`resource.attributes["a"]`}, sealed.ErrInvalidField},
		{"empty key", sealed.SignalLogs, []string{`attributes[""]`}, sealed.ErrInvalidField},
		{"duplicate", sealed.SignalLogs, []string{`attributes["a"]`, `attributes['a']`}, sealed.ErrDuplicateField},
		{"duplicate body", sealed.SignalLogs, []string{"body", "body"}, sealed.ErrDuplicateField},
		{"target", sealed.SignalLogs, []string{`attributes["enc"]`}, sealed.ErrTargetListed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := sealed.ParseFields(tc.signal, "enc", tc.fields)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestCheckTarget(t *testing.T) {
	t.Parallel()
	require.NoError(t, sealed.CheckTarget("stackit.encrypted.data"))
	for _, bad := range []string{"", " a", "a b", "a\n"} {
		require.ErrorIs(t, sealed.CheckTarget(bad), sealed.ErrInvalidTarget, bad)
	}
}

// testKey is a 32-byte key and its base64 encoding for the local driver.
func testKey() ([]byte, string) {
	raw := []byte("0123456789abcdef0123456789abcdef")
	return raw, base64.StdEncoding.EncodeToString(raw)
}

func newSealer(t *testing.T, signal sealed.Signal, target string) (*sealed.Sealer, ports.Decrypter) {
	t.Helper()
	_, encoded := testKey()
	opts := map[string]any{"key": encoded}
	crypter, err := local.New().NewCrypter(opts, validator.New(), slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	decrypter, err := local.New().NewDecrypter(opts, validator.New())
	require.NoError(t, err)
	sealer, err := sealed.NewSealer(crypter, signal, target)
	require.NoError(t, err)
	return sealer, decrypter
}

func b64url(t *testing.T, s string) []byte {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(s)
	require.NoError(t, err)
	return raw
}

func TestSealWritesJWECompactSerialization(t *testing.T) {
	t.Parallel()
	sealer, decrypter := newSealer(t, sealed.SignalLogs, "stackit.encrypted.data")
	compact, err := sealer.Seal([]byte(`{"attributes":[]}`))
	require.NoError(t, err)

	parts := strings.Split(compact, ".")
	require.Len(t, parts, 5)
	var header map[string]any
	require.NoError(t, json.Unmarshal(b64url(t, parts[0]), &header))
	assert.Equal(t, map[string]any{
		"alg": "A256KW", "enc": "A256GCM", "kid": decrypter.KeyID(),
		"tram.target": "stackit.encrypted.data", "tram.signal": "logs",
	}, header)
	assert.Len(t, b64url(t, parts[1]), 40, "the data key, wrapped with AES Key Wrap")
	assert.Len(t, b64url(t, parts[2]), 12)
	assert.Len(t, b64url(t, parts[4]), 16)
}

// rotatingCrypter returns another wrapped key on every call, like a crypter
// whose data key rotates.
type rotatingCrypter struct{ calls int }

func (c *rotatingCrypter) Encrypt(plaintext, _ []byte) ([]byte, []byte, error) {
	c.calls++
	sealed := append(make([]byte, 12), plaintext...)
	return append(sealed, make([]byte, 16)...), []byte{byte(c.calls)}, nil
}
func (*rotatingCrypter) KeyID() string        { return "k" }
func (*rotatingCrypter) KeyAlgorithm() string { return "A256KW" }

func TestSealCarriesTheWrappedKeyOfEachSeal(t *testing.T) {
	t.Parallel()
	sealer, err := sealed.NewSealer(&rotatingCrypter{}, sealed.SignalLogs, "enc")
	require.NoError(t, err)
	for want := range []byte{1, 2, 3} {
		compact, sealErr := sealer.Seal([]byte("x"))
		require.NoError(t, sealErr)
		assert.Equal(t, []byte{byte(want + 1)}, b64url(t, strings.Split(compact, ".")[1]))
	}
}

// unwrapRFC3394 is AES Key Unwrap as RFC 3394, 2.2.2 describes it.
func unwrapRFC3394(t *testing.T, kek, wrapped []byte) []byte {
	t.Helper()
	block, err := aes.NewCipher(kek)
	require.NoError(t, err)
	n := len(wrapped)/8 - 1
	a := binary.BigEndian.Uint64(wrapped)
	r := bytes.Clone(wrapped[8:])
	buf := make([]byte, 16)
	for j := 5; j >= 0; j-- {
		for i := n; i >= 1; i-- {
			binary.BigEndian.PutUint64(buf, a^uint64(n*j+i))
			copy(buf[8:], r[(i-1)*8:i*8])
			block.Decrypt(buf, buf)
			a = binary.BigEndian.Uint64(buf)
			copy(r[(i-1)*8:i*8], buf[8:])
		}
	}
	require.Equal(t, uint64(0xa6a6a6a6a6a6a6a6), a, "integrity check of the wrapped key")
	return r
}

// TestDecryptsAsRFC7516Prescribes decrypts without this package, only by
// the steps of RFC 7516, 5.2: unwrap the content key with the configured
// key (A256KW, RFC 3394), then AES-256-GCM over the ciphertext and tag, with
// the IV, and the ASCII of the encoded header as additional authenticated
// data. Any JWE library does the same.
func TestDecryptsAsRFC7516Prescribes(t *testing.T) {
	t.Parallel()
	sealer, _ := newSealer(t, sealed.SignalLogs, "enc")
	compact, err := sealer.Seal([]byte("plaintext"))
	require.NoError(t, err)

	parts := strings.Split(compact, ".")
	raw, _ := testKey()
	contentKey := unwrapRFC3394(t, raw, b64url(t, parts[1]))
	block, err := aes.NewCipher(contentKey)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(block)
	require.NoError(t, err)
	ciphertext := append(b64url(t, parts[3]), b64url(t, parts[4])...)
	plaintext, err := gcm.Open(nil, b64url(t, parts[2]), ciphertext, []byte(parts[0]))
	require.NoError(t, err)
	assert.Equal(t, "plaintext", string(plaintext))
}

func TestParseAndOpen(t *testing.T) {
	t.Parallel()
	sealer, decrypter := newSealer(t, sealed.SignalTraces, "enc")
	compact, err := sealer.Seal([]byte("secret"))
	require.NoError(t, err)

	jwe, err := sealed.ParseJWE(compact)
	require.NoError(t, err)
	assert.Equal(t, sealed.SignalTraces, jwe.Header.Signal)
	assert.Equal(t, "enc", jwe.Header.Target)
	plaintext, err := jwe.Open(context.Background(), decrypter)
	require.NoError(t, err)
	assert.Equal(t, "secret", string(plaintext))
}

func TestAlteredHeaderDoesNotOpen(t *testing.T) {
	t.Parallel()
	sealer, decrypter := newSealer(t, sealed.SignalLogs, "enc")
	compact, err := sealer.Seal([]byte("secret"))
	require.NoError(t, err)
	parts := strings.Split(compact, ".")
	var header map[string]any
	require.NoError(t, json.Unmarshal(b64url(t, parts[0]), &header))
	header["tram.target"] = "moved"
	altered, err := json.Marshal(header)
	require.NoError(t, err)
	parts[0] = base64.RawURLEncoding.EncodeToString(altered)

	jwe, err := sealed.ParseJWE(strings.Join(parts, "."))
	require.NoError(t, err)
	_, err = jwe.Open(context.Background(), decrypter)
	require.Error(t, err)
}

func TestParserChecksEveryJWE(t *testing.T) {
	t.Parallel()
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	iv, ct, tag := enc("123456789012"), enc("x"), enc("1234567890123456")
	kw := enc(`{"alg":"A256KW","enc":"A256GCM"}`)
	other := enc(`{"alg":"stackit-kms","enc":"A256GCM"}`)
	key := enc("wrapped")

	var parser sealed.Parser
	for range 2 {
		jwe, err := parser.Parse(kw + "." + key + "." + iv + "." + ct + "." + tag)
		require.NoError(t, err)
		assert.Equal(t, "A256KW", jwe.Header.Alg)
	}
	// The header is the cached one, the rest of the JWE is still checked.
	_, err := parser.Parse(kw + ".!!." + iv + "." + ct + "." + tag)
	require.ErrorIs(t, err, sealed.ErrMalformed)
	_, err = parser.Parse(kw + "." + key + "." + enc("1") + "." + ct + "." + tag)
	require.ErrorIs(t, err, sealed.ErrMalformed)

	jwe, err := parser.Parse(other + "." + enc("key") + "." + iv + "." + ct + "." + tag)
	require.NoError(t, err)
	assert.Equal(t, "stackit-kms", jwe.Header.Alg)
	assert.Equal(t, []byte("key"), jwe.WrappedKey)
	_, err = parser.Parse(
		enc(`{"alg":"A256KW","enc":"A256GCM","crit":["exp"]}`) + "." + key + "." + iv + "." + ct + "." + tag,
	)
	require.ErrorIs(t, err, sealed.ErrCritical)
}

func TestParseJWERefuses(t *testing.T) {
	t.Parallel()
	enc := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	iv, tag := enc("123456789012"), enc("1234567890123456")
	dir := enc(`{"alg":"A256KW","enc":"A256GCM"}`) + "." + enc("wrapped")
	ct := enc("x")
	cases := map[string]struct {
		compact string
		want    error
	}{
		"four parts":      {dir + "." + iv + "." + ct, sealed.ErrMalformed},
		"not base64url":   {dir + ".!!." + ct + "." + tag, sealed.ErrMalformed},
		"header not JSON": {enc("nope") + ".." + iv + "." + ct + "." + tag, sealed.ErrMalformed},
		"critical": {
			enc(`{"alg":"A256KW","enc":"A256GCM","crit":["exp"]}`) + ".." + iv + "." + ct + "." + tag,
			sealed.ErrCritical,
		},
		"key not base64url": {
			enc(`{"alg":"A256KW","enc":"A256GCM"}`) + ".!!." + iv + "." + ct + "." + tag,
			sealed.ErrMalformed,
		},
		"short IV":          {dir + "." + enc("123") + "." + ct + "." + tag, sealed.ErrMalformed},
		"short tag":         {dir + "." + iv + "." + ct + "." + enc("1"), sealed.ErrMalformed},
		"padded base64":     {dir + "." + iv + ".eA==." + tag, sealed.ErrMalformed},
		"old envelope form": {"CAESDGFlcy0yNTYtZ2Nt", sealed.ErrMalformed},
		"six parts":         {dir + "." + iv + "." + ct + "." + tag + ".", sealed.ErrMalformed},
		"bad ciphertext":    {dir + "." + iv + ".x." + tag, sealed.ErrMalformed},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := sealed.ParseJWE(tc.compact)
			require.ErrorIs(t, err, tc.want)
		})
	}
}

func TestBundleIsOTLPJSON(t *testing.T) {
	t.Parallel()
	raw, err := sealed.Bundle{
		Body:       &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "hi"}},
		Attributes: []*commonpb.KeyValue{str("user.email", "a@b.c")},
	}.Marshal()
	require.NoError(t, err)
	assert.JSONEq(t,
		`{"body":{"stringValue":"hi"},"attributes":[{"key":"user.email","value":{"stringValue":"a@b.c"}}]}`,
		string(raw))
}

func edgeValues() map[string]*commonpb.AnyValue {
	dbl := func(f float64) *commonpb.AnyValue {
		return &commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: f}}
	}
	return map[string]*commonpb.AnyValue{
		"escapes":      {Value: &commonpb.AnyValue_StringValue{StringValue: "q\"b\\n\nr\rt\tc\x01\x1f<>&\u2028ü😀"}},
		"empty":        {Value: &commonpb.AnyValue_StringValue{}},
		"int-max":      {Value: &commonpb.AnyValue_IntValue{IntValue: math.MaxInt64}},
		"int-min":      {Value: &commonpb.AnyValue_IntValue{IntValue: math.MinInt64}},
		"false":        {Value: &commonpb.AnyValue_BoolValue{}},
		"bytes":        {Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte{0xff, 0xfe, 0, 1}}},
		"no-bytes":     {Value: &commonpb.AnyValue_BytesValue{}},
		"no-value":     {},
		"nan":          dbl(math.NaN()),
		"inf":          dbl(math.Inf(1)),
		"minus-inf":    dbl(math.Inf(-1)),
		"tiny":         dbl(5e-324),
		"huge":         dbl(1e300),
		"zero":         dbl(0),
		"empty-array":  {Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{}}},
		"empty-kvlist": {Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{}}},
		"nested": {Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{
			Values: []*commonpb.KeyValue{{Key: "a", Value: &commonpb.AnyValue{
				Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
					Values: []*commonpb.AnyValue{dbl(-1.25), {}},
				}},
			}}},
		}}},
	}
}

func TestBundleMatchesProtojson(t *testing.T) {
	t.Parallel()
	for name, value := range edgeValues() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := &commonpb.KeyValue{Key: name, Value: value}
			raw, err := sealed.Bundle{Body: value, Attributes: []*commonpb.KeyValue{kv}}.Marshal()
			require.NoError(t, err)
			var got struct {
				Body       json.RawMessage   `json:"body"`
				Attributes []json.RawMessage `json:"attributes"`
			}
			require.NoError(t, json.Unmarshal(raw, &got))
			wantBody, err := protojson.Marshal(value)
			require.NoError(t, err)
			wantAttr, err := protojson.Marshal(kv)
			require.NoError(t, err)
			assert.JSONEq(t, string(wantBody), string(got.Body))
			require.Len(t, got.Attributes, 1)
			assert.JSONEq(t, string(wantAttr), string(got.Attributes[0]))
		})
	}

	kv := &commonpb.KeyValue{Key: "no-value"}
	raw, err := sealed.Bundle{Attributes: []*commonpb.KeyValue{kv}}.Marshal()
	require.NoError(t, err)
	want, err := protojson.Marshal(kv)
	require.NoError(t, err)
	assert.JSONEq(t, `{"attributes":[`+string(want)+`]}`, string(raw))
}

func TestBundleReadsProtojson(t *testing.T) {
	t.Parallel()
	for name, value := range edgeValues() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			kv := &commonpb.KeyValue{Key: name, Value: value}
			body, err := protojson.Marshal(value)
			require.NoError(t, err)
			attr, err := protojson.Marshal(kv)
			require.NoError(t, err)
			out, err := sealed.UnmarshalBundle(
				[]byte(`{"body":` + string(body) + `,"attributes":[` + string(attr) + `]}`),
			)
			require.NoError(t, err)
			assert.True(t, proto.Equal(value, out.Body), "body: %v", out.Body)
			require.Len(t, out.Attributes, 1)
			assert.True(t, proto.Equal(kv, out.Attributes[0]), "attribute: %v", out.Attributes[0])
		})
	}
}

func TestBundleReadsOTLPJSONVariants(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		json string
		want *commonpb.AnyValue
	}{
		"int as number": {`{"intValue": -12}`, &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: -12}}},
		"double as string": {
			`{"doubleValue": "2.5e3"}`,
			&commonpb.AnyValue{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 2500}},
		},
		"bytes unpadded": {
			`{"bytesValue": "AAEC/w"}`,
			&commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte{0, 1, 2, 0xff}}},
		},
		"bytes URL alphabet": {
			`{"bytesValue": "AAEC_w=="}`,
			&commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte{0, 1, 2, 0xff}}},
		},
		"escapes": {
			`{"stringValue": "\u00fc\ud83d\ude00\/\b\f\ud800"}`,
			&commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "ü😀/\b\f\ufffd"}},
		},
		"white space": {
			" {\n\t\"boolValue\" : true } ",
			&commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}},
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			out, err := sealed.UnmarshalBundle([]byte(`{"body":` + tc.json + `}`))
			require.NoError(t, err)
			assert.True(t, proto.Equal(tc.want, out.Body), "got %v", out.Body)
		})
	}
}

func TestUnmarshalBundleRefuses(t *testing.T) {
	t.Parallel()
	deep := strings.Repeat(`{"arrayValue":{"values":[`, 10001) + strings.Repeat(`]}}`, 10001)
	for name, raw := range map[string]string{
		"empty":            ``,
		"not an object":    `[]`,
		"unknown field":    `{"resource":{}}`,
		"repeated field":   `{"body":{},"body":{}}`,
		"trailing data":    `{} {}`,
		"two values":       `{"body":{"stringValue":"a","intValue":"1"}}`,
		"unknown value":    `{"body":{"uintValue":"1"}}`,
		"snake case":       `{"body":{"string_value":"a"}}`,
		"null":             `{"body":null}`,
		"int fraction":     `{"body":{"intValue":"1.5"}}`,
		"int overflow":     `{"body":{"intValue":"9223372036854775808"}}`,
		"leading zero":     `{"body":{"doubleValue":01}}`,
		"double word":      `{"body":{"doubleValue":"inf"}}`,
		"bool as string":   `{"body":{"boolValue":"true"}}`,
		"bad base64":       `{"body":{"bytesValue":"*"}}`,
		"raw control char": "{\"body\":{\"stringValue\":\"a\x01\"}}",
		"invalid UTF-8":    "{\"body\":{\"stringValue\":\"\xff\"}}",
		"bad escape":       `{"body":{"stringValue":"\x"}}`,
		"unterminated":     `{"body":{"stringValue":"a`,
		"kv unknown field": `{"attributes":[{"key":"a","type":1}]}`,
		"list field":       `{"body":{"arrayValue":{"items":[]}}}`,
		"too deep":         `{"body":` + deep + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := sealed.UnmarshalBundle([]byte(raw))
			require.ErrorIs(t, err, sealed.ErrMalformed)
		})
	}
}

func FuzzUnmarshalBundle(f *testing.F) {
	for _, value := range edgeValues() {
		raw, err := sealed.Bundle{Body: value, Attributes: []*commonpb.KeyValue{{Key: "k", Value: value}}}.Marshal()
		require.NoError(f, err)
		f.Add(raw)
	}
	f.Fuzz(func(t *testing.T, raw []byte) {
		in, err := sealed.UnmarshalBundle(raw)
		if err != nil {
			return
		}
		again, err := in.Marshal()
		require.NoError(t, err)
		out, err := sealed.UnmarshalBundle(again)
		require.NoError(t, err)
		assert.True(t, proto.Equal(in.Body, out.Body))
		require.Len(t, out.Attributes, len(in.Attributes))
		for i := range in.Attributes {
			assert.True(t, proto.Equal(in.Attributes[i], out.Attributes[i]))
		}
	})
}

func TestBundleRefusesInvalidUTF8(t *testing.T) {
	t.Parallel()
	_, err := sealed.Bundle{Attributes: []*commonpb.KeyValue{str("k", "\xff")}}.Marshal()
	require.ErrorIs(t, err, sealed.ErrInvalidUTF8)
	_, err = sealed.Bundle{Attributes: []*commonpb.KeyValue{str("\xff", "v")}}.Marshal()
	require.ErrorIs(t, err, sealed.ErrInvalidUTF8)
}

func TestBundleKeepsTypes(t *testing.T) {
	t.Parallel()
	in := sealed.Bundle{
		Body: &commonpb.AnyValue{Value: &commonpb.AnyValue_BytesValue{BytesValue: []byte{0, 1, 2}}},
		Attributes: []*commonpb.KeyValue{
			str("s", "text"),
			{Key: "i", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_IntValue{IntValue: -7}}},
			{Key: "b", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_BoolValue{BoolValue: true}}},
			{Key: "a", Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_ArrayValue{ArrayValue: &commonpb.ArrayValue{
				Values: []*commonpb.AnyValue{{Value: &commonpb.AnyValue_DoubleValue{DoubleValue: 1.5}}},
			}}}},
			{
				Key: "m",
				Value: &commonpb.AnyValue{Value: &commonpb.AnyValue_KvlistValue{KvlistValue: &commonpb.KeyValueList{
					Values: []*commonpb.KeyValue{str("nested", "v")},
				}}},
			},
		},
	}
	raw, err := in.Marshal()
	require.NoError(t, err)
	out, err := sealed.UnmarshalBundle(raw)
	require.NoError(t, err)
	assert.True(t, proto.Equal(in.Body, out.Body))
	require.Len(t, out.Attributes, len(in.Attributes))
	for i := range in.Attributes {
		assert.True(t, proto.Equal(in.Attributes[i], out.Attributes[i]), in.Attributes[i].GetKey())
	}

	empty, err := sealed.Bundle{}.Marshal()
	require.NoError(t, err)
	out, err = sealed.UnmarshalBundle(empty)
	require.NoError(t, err)
	assert.Nil(t, out.Body)
	assert.Empty(t, out.Attributes)
}

func TestTakeAndRestore(t *testing.T) {
	t.Parallel()
	fields, err := sealed.ParseFields(
		sealed.SignalLogs,
		"enc",
		[]string{"body", `attributes["secret"]`, `attributes["absent"]`},
	)
	require.NoError(t, err)
	attrs := []*commonpb.KeyValue{str("keep", "1"), str("secret", "s")}
	body := &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: "b"}}

	bundle, rest, restBody, err := sealed.Take(fields, "enc", attrs, body)
	require.NoError(t, err)
	assert.Nil(t, restBody)
	assert.Equal(t, []*commonpb.KeyValue{attrs[0]}, rest)
	assert.Same(t, body, bundle.Body)
	assert.Equal(t, []*commonpb.KeyValue{attrs[1]}, bundle.Attributes)
	assert.Len(t, attrs, 2, "Take must not modify its input")

	restored, restoredBody, err := bundle.Restore(rest, restBody)
	require.NoError(t, err)
	assert.Same(t, body, restoredBody)
	assert.Equal(t, attrs, restored)
}

func TestTakeRefusesAnEntryWithTheTarget(t *testing.T) {
	t.Parallel()
	fields, err := sealed.ParseFields(sealed.SignalLogs, "enc", []string{`attributes["a"]`})
	require.NoError(t, err)
	_, _, _, err = sealed.Take(fields, "enc", []*commonpb.KeyValue{str("enc", "x")}, nil)
	require.ErrorIs(t, err, sealed.ErrTargetPresent)
}

func TestRestoreRefusesToOverwrite(t *testing.T) {
	t.Parallel()
	bundle := sealed.Bundle{Attributes: []*commonpb.KeyValue{str("a", "sealed")}}
	_, _, err := bundle.Restore([]*commonpb.KeyValue{str("a", "added later")}, nil)
	require.ErrorIs(t, err, sealed.ErrConflict)

	withBody := sealed.Bundle{Body: &commonpb.AnyValue{}}
	_, _, err = withBody.Restore(nil, &commonpb.AnyValue{})
	require.ErrorIs(t, err, sealed.ErrConflict)
}
