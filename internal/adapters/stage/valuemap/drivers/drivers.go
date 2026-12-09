// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package drivers is the one place that knows the concrete drivers of the
// value map stage. The stage creates a [Factory] to resolve the `driver` of
// its spec; its tests may inject another [driver.Factory] instead.
package drivers

import (
	"github.com/go-playground/validator/v10"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/natskv"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/static"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
)

// Factory returns the driver a value map spec names.
type Factory struct {
	validator *validator.Validate
}

var _ driver.Factory[table.Driver] = (*Factory)(nil)

func NewFactory(validator *validator.Validate) *Factory {
	return &Factory{validator: validator}
}

// Driver returns the driver called name.
func (f *Factory) Driver(name string) (table.Driver, error) {
	switch name {
	case static.Name:
		return static.New(f.validator), nil
	case natskv.Name:
		return natskv.New(f.validator), nil
	default:
		return nil, driver.Unknown(name, Names()...)
	}
}

// Names are the names of the drivers.
func Names() []string {
	return []string{static.Name, natskv.Name}
}

// Specs returns, by driver name, the options struct of every driver, for
// the component reference (ADR 0023).
func Specs() map[string]any {
	return map[string]any{static.Name: static.Spec{}, natskv.Name: natskv.Spec{}}
}
