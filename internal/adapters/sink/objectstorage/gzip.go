// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package objectstorage

import (
	"bytes"
	"compress/gzip"
	"io"
	"sync"
)

//nolint:gochecknoglobals // Share default-compression writers across object storage sink instances.
var gzipWriters sync.Pool

func gzipBytes(data []byte) ([]byte, error) {
	var buffer bytes.Buffer
	writer, ok := gzipWriters.Get().(*gzip.Writer)
	if ok {
		writer.Reset(&buffer)
	} else {
		writer = gzip.NewWriter(&buffer)
	}

	_, writeErr := writer.Write(data)
	closeErr := writer.Close()
	// Detach the buffer so the pool does not retain the compressed payload.
	writer.Reset(io.Discard)
	gzipWriters.Put(writer)

	if writeErr != nil {
		return nil, writeErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	return buffer.Bytes(), nil
}
