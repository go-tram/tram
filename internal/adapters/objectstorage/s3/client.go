// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package s3

import (
	"fmt"
	"net/url"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

func newClient(cfg *Spec) (*minio.Client, func(), error) {
	endpoint, secure, err := parseEndpoint(cfg.Endpoint)
	if err != nil {
		return nil, nil, err
	}

	creds := credentials.NewEnvAWS()
	if cfg.Credentials != nil {
		creds = credentials.NewStaticV4(
			cfg.Credentials.AccessKeyID,
			cfg.Credentials.SecretAccessKey,
			cfg.Credentials.SessionToken,
		)
	}

	transport, err := minio.DefaultTransport(secure)
	if err != nil {
		return nil, nil, fmt.Errorf("create S3 HTTP transport: %w", err)
	}

	options := &minio.Options{
		Creds:        creds,
		Secure:       secure,
		Region:       cfg.Region,
		BucketLookup: minio.BucketLookupAuto,
		Transport:    transport,
	}
	if cfg.ForcePathStyle {
		options.BucketLookup = minio.BucketLookupPath
	}
	client, err := minio.New(endpoint, options)
	if err != nil {
		transport.CloseIdleConnections()
		return nil, nil, fmt.Errorf("create MinIO client: %w", err)
	}
	return client, transport.CloseIdleConnections, nil
}

func parseEndpoint(raw string) (string, bool, error) {
	endpoint, err := url.Parse(raw)
	if err != nil {
		return "", false, fmt.Errorf("invalid endpoint URL")
	}
	if (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.Host == "" ||
		(endpoint.Path != "" && endpoint.Path != "/") || endpoint.ForceQuery || endpoint.RawQuery != "" || endpoint.Fragment != "" || endpoint.User != nil {
		return "", false, fmt.Errorf(
			"invalid endpoint: expected an http or https URL with a host and optional trailing slash",
		)
	}
	return endpoint.Host, endpoint.Scheme == "https", nil
}
