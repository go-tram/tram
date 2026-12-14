// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package claimchecktest provides an in-memory object store for tests of the
// broker claim check.
package claimchecktest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/go-tram/tram/internal/adapters/objectstorage"
)

// Name is the driver name the tests register the memory store under.
const Name = "memory"

// ErrFailing is the error of a store set to fail.
var ErrFailing = errors.New("store failing")

// Memory is an object store driver whose stores share one in-memory bucket.
type Memory struct {
	mu      sync.Mutex
	objects map[string]objectstorage.Object
	fail    bool
}

var (
	_ objectstorage.Driver = (*Memory)(nil)
	_ objectstorage.Reader = (*Memory)(nil)
)

func NewMemory() *Memory {
	return &Memory{objects: map[string]objectstorage.Object{}}
}

// NewStore returns the memory itself; it takes no options.
func (m *Memory) NewStore(map[string]any) (objectstorage.Store, error) { return m, nil }

// Location is the URI of the in-memory bucket.
const Location = "memory://claims/"

// Location returns the URI of the in-memory bucket.
func (m *Memory) Location() string { return Location }

// CheckKey refuses empty keys and keys with "bad" in them.
func (m *Memory) CheckKey(key string) error {
	if key == "" || strings.Contains(key, "bad") {
		return fmt.Errorf("invalid key %q", key)
	}
	return nil
}

func (m *Memory) Put(_ context.Context, object objectstorage.Object) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return ErrFailing
	}
	object.Body = bytes.Clone(object.Body)
	m.objects[object.Key] = object
	return nil
}

func (m *Memory) Get(_ context.Context, key string) (io.ReadCloser, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fail {
		return nil, ErrFailing
	}
	object, ok := m.objects[key]
	if !ok {
		return nil, fmt.Errorf("%w: %s", objectstorage.ErrNotFound, key)
	}
	return io.NopCloser(bytes.NewReader(object.Body)), nil
}

func (m *Memory) Close() error { return nil }

// Fail makes Put and Get fail with ErrFailing until called with false.
func (m *Memory) Fail(fail bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fail = fail
}

// Keys returns the keys of the stored objects, sorted.
func (m *Memory) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Sorted(maps.Keys(m.objects))
}

// Object returns the object stored under key.
func (m *Memory) Object(key string) (objectstorage.Object, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	object, ok := m.objects[key]
	return object, ok
}

// Set stores body under key as it is, e.g. to corrupt an object.
func (m *Memory) Set(key string, body []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[key] = objectstorage.Object{Key: key, Body: bytes.Clone(body)}
}

// Delete removes the object under key.
func (m *Memory) Delete(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
}
