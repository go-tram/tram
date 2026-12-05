// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package drivers resolves the object storage drivers by name.
package drivers

import (
	"github.com/go-playground/validator/v10"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/objectstorage/s3"
)

type Factory struct {
	validator *validator.Validate
}

var _ driver.Factory[objectstorage.Driver] = (*Factory)(nil)

func NewFactory(validator *validator.Validate) *Factory {
	return &Factory{validator: validator}
}

func (f *Factory) Driver(name string) (objectstorage.Driver, error) {
	switch name {
	case s3.Name:
		return s3.New(f.validator), nil
	default:
		return nil, driver.Unknown(name, Names()...)
	}
}

func Names() []string {
	return []string{s3.Name}
}

// Specs returns the options type of each driver, for the component reference.
func Specs() map[string]any {
	return map[string]any{s3.Name: s3.Spec{}}
}
