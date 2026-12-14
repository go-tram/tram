// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

//nolint:testpackage // The fixture replaces the store's private uploader.
package s3

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/require"

	"github.com/go-tram/tram/internal/adapters/objectstorage"
)

func validOptions() map[string]any {
	return map[string]any{
		"endpoint":         "http://minio:9000",
		"bucket":           "telemetry",
		"region":           "eu-central-1",
		"force_path_style": true,
		"credentials": map[string]any{
			"access_key_id":     "minio",
			"secret_access_key": "minio-secret",
		},
	}
}

func TestNewStoreRejectsInvalidOptions(t *testing.T) {
	t.Parallel()

	cases := []struct {
		field string
		value any
	}{
		{"endpoint", "http://localhost:9000/path"},
		{"endpoint", "localhost:9000"},
		{"bucket", "../bucket"},
		{"credentials", map[string]any{"access_key_id": "id"}},
		{"unknown", true},
	}
	for _, tt := range cases {
		t.Run(tt.field, func(t *testing.T) {
			t.Parallel()
			opts := validOptions()
			opts[tt.field] = tt.value
			store, err := New(validator.New(validator.WithRequiredStructEnabled())).NewStore(opts)
			require.Error(t, err)
			require.Nil(t, store)
		})
	}

	store, err := New(validator.New(validator.WithRequiredStructEnabled())).NewStore(validOptions())
	require.NoError(t, err)
	require.NoError(t, store.Close())
}

// The location names the bucket but not the endpoint.
func TestLocation(t *testing.T) {
	t.Parallel()

	store, err := New(validator.New(validator.WithRequiredStructEnabled())).NewStore(validOptions())
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.Equal(t, "s3://telemetry/", store.Location())
}

func TestCheckKey(t *testing.T) {
	t.Parallel()
	store := &Store{}

	require.NoError(t, store.CheckKey("logs/api/2026/12/04/0193.pb.gz"))
	for _, key := range []string{"", "/logs/a.pb", "logs//a.pb", "logs/./a.pb", "logs/../a.pb", "logs/.."} {
		require.Error(t, store.CheckKey(key), key)
	}
}

type failingClient struct {
	err error
}

func (u failingClient) PutObject(
	context.Context, string, string, io.Reader, int64, minio.PutObjectOptions,
) (minio.UploadInfo, error) {
	return minio.UploadInfo{}, u.err
}

func (u failingClient) GetObject(context.Context, string, string, minio.GetObjectOptions) (*minio.Object, error) {
	return nil, u.err
}

func TestPutClassifiesErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code     string
		rejected bool
	}{
		{code: "XMinioInvalidObjectName", rejected: true},
		{code: "InvalidObjectName", rejected: true},
		{code: "KeyTooLongError", rejected: true},
		{code: "EntityTooLarge", rejected: true},
		{code: "InvalidArgument", rejected: true},
		{code: "AccessDenied"},
		{code: "NoSuchBucket"},
		{code: "SlowDown"},
		{code: "InternalError"},
	}
	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			store := &Store{client: failingClient{err: minio.ErrorResponse{Code: tt.code}}, bucket: "otlp"}

			err := store.Put(t.Context(), objectstorage.Object{Key: "logs/a.pb", Body: []byte("x")})
			require.Error(t, err)
			require.Equal(t, tt.rejected, errors.Is(err, objectstorage.ErrRejected))
			require.ErrorContains(t, err, "s3://otlp/logs/a.pb")
		})
	}
}

func TestGetClassifiesErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		code     string
		notFound bool
	}{
		{code: "NoSuchKey", notFound: true},
		{code: "AccessDenied"},
		{code: "InternalError"},
	}
	for _, tt := range tests {
		t.Run(tt.code, func(t *testing.T) {
			t.Parallel()
			store := &Store{client: failingClient{err: minio.ErrorResponse{Code: tt.code}}, bucket: "otlp"}

			_, err := store.Get(t.Context(), "logs/a.pb")
			require.Error(t, err)
			require.Equal(t, tt.notFound, errors.Is(err, objectstorage.ErrNotFound))
			require.ErrorContains(t, err, "s3://otlp/logs/a.pb")
		})
	}
}
