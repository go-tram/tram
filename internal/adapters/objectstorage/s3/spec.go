// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package s3

// Spec holds the options of the s3 driver, under `s3:` in an object storage
// sink spec.
type Spec struct {
	// HTTP or HTTPS object storage endpoint, including its scheme.
	Endpoint string `json:"endpoint" validate:"required,url"`
	// Existing destination bucket.
	Bucket string `json:"bucket" validate:"required"`
	// S3 region when the endpoint requires one.
	Region string `json:"region,omitempty"`
	// Use path-style addressing (/bucket/key).
	ForcePathStyle bool `json:"force_path_style,omitempty" default:"false"`

	// Static credentials. By default the driver reads AWS environment credentials.
	Credentials *CredentialsSpec `json:"credentials,omitempty"`
}

type CredentialsSpec struct {
	// Access key for static credentials.
	AccessKeyID string `json:"access_key_id" validate:"required"`
	// Secret key for static credentials.
	SecretAccessKey string `json:"secret_access_key" validate:"required"`
	// Session token for temporary static credentials.
	SessionToken string `json:"session_token,omitempty"`
}
