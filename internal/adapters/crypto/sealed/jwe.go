// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sealed

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/go-tram/tram/internal/ports"
)

// ContentEncryption is the JWE `enc` (RFC 7518) of every bundle: AES-256-GCM
// with a 96-bit IV and a 128-bit tag.
const ContentEncryption = "A256GCM"

const (
	gcmIVSize  = 12
	gcmTagSize = 16
	// jweParts is the number of parts of the JWE compact serialization:
	// header, encrypted key, IV, ciphertext and tag.
	jweParts = 5
)

var (
	// ErrMalformed is a target attribute that does not hold a JWE this
	// package can read.
	ErrMalformed = errors.New("malformed JWE")
	// ErrCritical is a JWE with a `crit` header: it names extensions a
	// reader has to understand, and this package understands none.
	ErrCritical = errors.New("JWE has critical header parameters")
)

// b64 is the base64url encoding without padding that JWE uses.
var b64 = base64.RawURLEncoding //nolint:gochecknoglobals // An alias of a package-level encoding.

// Header is the JWE protected header of a bundle. JWE authenticates it with
// the ciphertext, so none of its values can be altered. Target and Signal
// are private header parameters (RFC 7516, 4.3) that bind a bundle to where
// it was sealed: a reader compares them with where it found the bundle.
type Header struct {
	// Alg is the key management algorithm that wrapped the content key:
	// `A256KW` for a local key, or the KMS, e.g. `stackit-kms`.
	Alg string `json:"alg"`
	// Enc is the content encryption, always [ContentEncryption].
	Enc string `json:"enc"`
	// Kid identifies the key and its version.
	Kid string `json:"kid,omitempty"`
	// Target is the attribute the bundle is stored in.
	Target string `json:"tram.target"`
	// Signal is the kind of entry the bundle was taken from.
	Signal Signal `json:"tram.signal"`
	// Crit is read only to refuse it.
	Crit []string `json:"crit,omitempty"`
}

// Sealer encrypts the bundles of one signal into a target. The header is
// the same for every bundle and the wrapped key for those of one data key,
// so both are encoded once. It is safe for concurrent use.
type Sealer struct {
	crypter    ports.Crypter
	header     string
	wrappedKey atomic.Pointer[encodedKey]
}

// encodedKey is a wrapped key and its base64url encoding.
type encodedKey struct {
	raw     []byte
	encoded string
}

// NewSealer returns a sealer for the bundles of signal stored in target.
func NewSealer(crypter ports.Crypter, signal Signal, target string) (*Sealer, error) {
	header, err := json.Marshal(Header{
		Alg:    crypter.KeyAlgorithm(),
		Enc:    ContentEncryption,
		Kid:    crypter.KeyID(),
		Target: target,
		Signal: signal,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal JWE header: %w", err)
	}
	return &Sealer{crypter: crypter, header: b64.EncodeToString(header)}, nil
}

// encodeWrappedKey returns the base64url encoding of wrapped, which is
// mostly the one of the last call.
func (s *Sealer) encodeWrappedKey(wrapped []byte) string {
	if last := s.wrappedKey.Load(); last != nil && bytes.Equal(last.raw, wrapped) {
		return last.encoded
	}
	key := &encodedKey{raw: wrapped, encoded: b64.EncodeToString(wrapped)}
	s.wrappedKey.Store(key)
	return key.encoded
}

// Seal returns the JWE compact serialization (RFC 7516, 7.1) of plaintext:
// header, encrypted key, IV, ciphertext and tag, each base64url-encoded and
// joined by dots. The additional authenticated data is the encoded header,
// as RFC 7516 prescribes.
func (s *Sealer) Seal(plaintext []byte) (string, error) {
	sealed, wrapped, err := s.crypter.Encrypt(plaintext, []byte(s.header))
	if err != nil {
		return "", err
	}
	wrappedKey := s.encodeWrappedKey(wrapped)
	if len(sealed) < gcmIVSize+gcmTagSize {
		return "", fmt.Errorf("%w: crypter returned %d bytes", ErrMalformed, len(sealed))
	}
	iv := sealed[:gcmIVSize]
	ciphertext := sealed[gcmIVSize : len(sealed)-gcmTagSize]
	tag := sealed[len(sealed)-gcmTagSize:]

	var out strings.Builder
	out.Grow(len(s.header) + len(wrappedKey) + b64.EncodedLen(len(sealed)) + jweParts)
	out.WriteString(s.header)
	out.WriteByte('.')
	out.WriteString(wrappedKey)
	out.WriteByte('.')
	out.WriteString(b64.EncodeToString(iv))
	out.WriteByte('.')
	out.WriteString(b64.EncodeToString(ciphertext))
	out.WriteByte('.')
	out.WriteString(b64.EncodeToString(tag))
	return out.String(), nil
}

// JWE is a parsed JWE in compact serialization.
type JWE struct {
	Header     Header
	WrappedKey []byte

	protected string
	// sealed is the IV, the ciphertext and the tag in one buffer, the form
	// the crypto drivers take.
	sealed []byte
}

// ParseJWE reads a JWE in compact serialization. It checks the form, not
// the values of the header: that is up to the reader.
func ParseJWE(compact string) (JWE, error) {
	return new(Parser).Parse(compact)
}

// Parser reads JWEs like [ParseJWE] and keeps the header it read last, for
// the JWEs of one sealer share theirs. It is safe for concurrent use.
type Parser struct {
	last atomic.Pointer[parsedHeader]
}

type parsedHeader struct {
	protected string
	header    Header
}

// Parse reads a JWE in compact serialization, as [ParseJWE].
func (p *Parser) Parse(compact string) (JWE, error) {
	protected, rest, _ := strings.Cut(compact, ".")
	wrapped, rest, _ := strings.Cut(rest, ".")
	iv, rest, _ := strings.Cut(rest, ".")
	ciphertext, tag, ok := strings.Cut(rest, ".")
	if !ok || strings.Contains(tag, ".") {
		return JWE{}, fmt.Errorf("%w: %d parts, want %d", ErrMalformed, strings.Count(compact, ".")+1, jweParts)
	}
	header, err := p.header(protected)
	if err != nil {
		return JWE{}, err
	}
	wrappedKey, err := b64.DecodeString(wrapped)
	if err != nil {
		return JWE{}, fmt.Errorf("%w: part 2 is not base64url", ErrMalformed)
	}
	if b64.DecodedLen(len(iv)) != gcmIVSize || b64.DecodedLen(len(tag)) != gcmTagSize {
		return JWE{}, fmt.Errorf("%w: IV or tag of the wrong size", ErrMalformed)
	}
	sealed := make([]byte, gcmIVSize+b64.DecodedLen(len(ciphertext))+gcmTagSize)
	n := 0
	for _, part := range []string{iv, ciphertext, tag} {
		written, decodeErr := b64.Decode(sealed[n:], []byte(part))
		if decodeErr != nil {
			return JWE{}, fmt.Errorf("%w: IV, ciphertext or tag is not base64url", ErrMalformed)
		}
		n += written
	}
	if n != len(sealed) {
		return JWE{}, fmt.Errorf("%w: IV or tag of the wrong size", ErrMalformed)
	}
	return JWE{Header: header, WrappedKey: wrappedKey, protected: protected, sealed: sealed}, nil
}

// header reads the protected header, or takes the one read last if it is
// the same.
func (p *Parser) header(protected string) (Header, error) {
	if last := p.last.Load(); last != nil && last.protected == protected {
		return last.header, nil
	}
	raw, err := b64.DecodeString(protected)
	if err != nil {
		return Header{}, fmt.Errorf("%w: part 1 is not base64url", ErrMalformed)
	}
	var header Header
	if err = json.Unmarshal(raw, &header); err != nil {
		return Header{}, fmt.Errorf("%w: header: %w", ErrMalformed, err)
	}
	if len(header.Crit) > 0 {
		return Header{}, fmt.Errorf("%w: %v", ErrCritical, header.Crit)
	}
	p.last.Store(&parsedHeader{protected: protected, header: header})
	return header, nil
}

// Open decrypts the JWE with decrypter, which unwraps the wrapped key first.
func (j JWE) Open(ctx context.Context, decrypter ports.Decrypter) ([]byte, error) {
	return decrypter.Decrypt(ctx, j.WrappedKey, j.sealed, []byte(j.protected))
}
