// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package objectstorage is the contract between the object storage sink and
// the drivers for storage APIs. The sink implements TRAM's semantics once:
// object keys, encoding, compression and how a delivery ends. A driver only
// stores finished objects in one storage API. The broker source and sink use
// the same drivers for their claim check, which reads objects back, see
// Reader.
package objectstorage

import (
	"context"
	"errors"
	"io"
)

// ErrRejected marks an object the store refuses for good, e.g. for its key or
// size. Storing the same object again fails again, so the sink rejects the
// event instead of retrying it.
var ErrRejected = errors.New("object rejected")

// ErrNotFound marks an object that is not in the store.
var ErrNotFound = errors.New("object not found")

// Driver creates stores from the driver's options.
type Driver interface {
	// NewStore creates a store from opts without contacting the storage.
	NewStore(opts map[string]any) (Store, error)
}

// Object is one finished object to store.
type Object struct {
	Key             string
	Body            []byte
	ContentType     string
	ContentEncoding string
}

// Store puts objects into one storage location, e.g. an S3 bucket.
type Store interface {
	// Location returns the URI that an object's key is appended to for the
	// object's URI, e.g. "s3://bucket/".
	Location() string
	// CheckKey returns an error if no object could ever be stored under key.
	// The sink rejects such events before it stores any of their objects.
	CheckKey(key string) error
	// Put stores the object. An error wrapping ErrRejected is permanent;
	// any other error is temporary.
	Put(ctx context.Context, object Object) error
	// Close releases the store's connections.
	Close() error
}

// Reader is a store that also reads objects back.
type Reader interface {
	Store
	// Get opens the object stored under key. An error wrapping ErrNotFound
	// means there is no such object; any other error is temporary.
	Get(ctx context.Context, key string) (io.ReadCloser, error)
}
