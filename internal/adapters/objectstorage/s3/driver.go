// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package s3 is the object storage driver for the S3 API: AWS and
// S3-compatible stores such as MinIO, SeaweedFS, Ceph or STACKIT, through the
// MinIO client.
package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/go-playground/validator/v10"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/s3utils"

	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

// Name is the driver's name, the `driver` field of an object storage spec and
// the key of its options.
const Name = "s3"

type Driver struct {
	validator *validator.Validate
}

var _ objectstorage.Driver = (*Driver)(nil)

func New(validator *validator.Validate) *Driver {
	return &Driver{validator: validator}
}

func (d *Driver) NewStore(opts map[string]any) (objectstorage.Store, error) {
	spec, err := domain.ParseSpec(opts, &Spec{})
	if err != nil {
		return nil, fmt.Errorf("s3 options: %w", err)
	}
	if err = d.validator.Struct(spec); err != nil {
		return nil, fmt.Errorf("s3 options: %w", err)
	}
	if err = s3utils.CheckValidBucketName(spec.Bucket); err != nil {
		return nil, fmt.Errorf("invalid S3 bucket: %w", err)
	}
	client, closeClient, err := newClient(spec)
	if err != nil {
		return nil, err
	}
	return &Store{client: client, closeClient: closeClient, bucket: spec.Bucket}, nil
}

type objectClient interface {
	PutObject(context.Context, string, string, io.Reader, int64, minio.PutObjectOptions) (minio.UploadInfo, error)
	GetObject(context.Context, string, string, minio.GetObjectOptions) (*minio.Object, error)
}

// Store puts objects into one bucket and reads them back.
type Store struct {
	client      objectClient
	closeClient func()
	bucket      string
}

var _ objectstorage.Reader = (*Store)(nil)

// Location is "s3://<bucket>/", the form of object URIs that the AWS CLI and
// most S3 tools use; it names no endpoint.
func (s *Store) Location() string {
	return "s3://" + s.bucket + "/"
}

// CheckKey also rejects keys that AWS accepts but other S3-compatible stores
// such as MinIO refuse: a leading slash, empty segments and "." or ".."
// segments.
func (s *Store) CheckKey(key string) error {
	if err := s3utils.CheckValidObjectName(key); err != nil {
		return err
	}
	for segment := range strings.SplitSeq(key, "/") {
		switch segment {
		case "":
			return fmt.Errorf("key %q has a leading slash or an empty path segment", key)
		case ".", "..":
			return fmt.Errorf("key %q has a %q path segment", key, segment)
		}
	}
	return nil
}

func (s *Store) Put(ctx context.Context, object objectstorage.Object) error {
	options := minio.PutObjectOptions{ContentType: object.ContentType, ContentEncoding: object.ContentEncoding}
	_, err := s.client.PutObject(
		ctx, s.bucket, object.Key, bytes.NewReader(object.Body), int64(len(object.Body)), options,
	)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("put s3://%s/%s: %w", s.bucket, object.Key, err)
	if objectRejected(err) {
		return fmt.Errorf("%w: %w", objectstorage.ErrRejected, err)
	}
	return err
}

// Get opens the object; minio reads it lazily, so Get asks for its metadata
// first to tell a missing object from a broken connection.
func (s *Store) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	object, err := s.client.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err == nil {
		_, err = object.Stat()
		if err != nil {
			_ = object.Close()
		}
	}
	if err == nil {
		return object, nil
	}
	err = fmt.Errorf("get s3://%s/%s: %w", s.bucket, key, err)
	if response, ok := errors.AsType[minio.ErrorResponse](err); ok && response.Code == "NoSuchKey" {
		return nil, fmt.Errorf("%w: %w", objectstorage.ErrNotFound, err)
	}
	return nil, err
}

func (s *Store) Close() error {
	s.closeClient()
	return nil
}

// objectRejected reports whether the store refused the object itself. Retrying
// the same key or payload fails again.
func objectRejected(err error) bool {
	response, ok := errors.AsType[minio.ErrorResponse](err)
	if !ok {
		return false
	}
	switch response.Code {
	case "InvalidArgument", "InvalidObjectName", "KeyTooLongError", "EntityTooLarge", "XMinioInvalidObjectName":
		return true
	default:
		return false
	}
}
