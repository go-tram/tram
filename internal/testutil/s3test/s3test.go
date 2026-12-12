// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package s3test starts SeaweedFS as an S3-compatible store for tests and
// benchmarks.
package s3test

import (
	"context"
	"testing"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/go-tram/tram/internal/testutil/containertest"
)

const (
	Image  = "chrislusf/seaweedfs:4.56"
	Bucket = "otlp"
	Region = "eu-central-1"
	User   = "admin"
	Secret = "admin123"

	port = "8333/tcp"

	startTimeout = 2 * time.Minute
	probeEvery   = 100 * time.Millisecond
)

// Store is a running SeaweedFS with the bucket Bucket.
type Store struct {
	// Endpoint is the store's URL, with scheme.
	Endpoint string
	Client   *minio.Client
}

// Start starts SeaweedFS and waits until its bucket exists; it skips tb
// without a container runtime.
func Start(tb testing.TB) Store {
	tb.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), startTimeout)
	defer cancel()
	containertest.SkipWithoutRuntime(ctx, tb)

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        Image,
		Cmd:          []string{"mini", "-dir=/data", "-ip.bind=0.0.0.0"},
		ExposedPorts: []string{port},
		Env: map[string]string{
			"AWS_ACCESS_KEY_ID": User, "AWS_SECRET_ACCESS_KEY": Secret, "S3_BUCKET": Bucket,
		},
		WaitingFor: wait.ForListeningPort(port),
		Started:    true,
	})
	testcontainers.CleanupContainer(tb, container)
	if err != nil {
		tb.Fatalf("start SeaweedFS container: %v", err)
	}
	endpoint, err := container.PortEndpoint(ctx, port, "")
	if err != nil {
		tb.Fatalf("get SeaweedFS endpoint: %v", err)
	}
	client, err := minio.New(endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(User, Secret, ""),
		Region: Region, BucketLookup: minio.BucketLookupPath,
	})
	if err != nil {
		tb.Fatalf("create S3 client: %v", err)
	}
	for {
		probe, stop := context.WithTimeout(ctx, time.Second)
		exists, checkErr := client.BucketExists(probe, Bucket)
		stop()
		if checkErr == nil && exists {
			break
		}
		select {
		case <-ctx.Done():
			tb.Fatalf("SeaweedFS did not create bucket %s: %v", Bucket, checkErr)
		case <-time.After(probeEvery):
		}
	}
	return Store{Endpoint: "http://" + endpoint, Client: client}
}

// Options are the options of TRAM's s3 driver for the store.
func (s Store) Options() map[string]any {
	return map[string]any{
		"endpoint": s.Endpoint, "bucket": Bucket, "region": Region, "force_path_style": true,
		"credentials": map[string]any{"access_key_id": User, "secret_access_key": Secret},
	}
}
