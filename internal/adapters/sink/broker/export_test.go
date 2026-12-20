// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package broker

import (
	"log/slog"

	"github.com/go-playground/validator/v10"

	contract "github.com/go-tram/tram/internal/adapters/broker"
	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/core/domain"
)

// NewWithDrivers exposes newSink to the tests, which inject the in-memory driver.
func NewWithDrivers(
	sink domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	driverFactory driver.Factory[contract.PublisherDriver],
) (*Sink, error) {
	return newSink(sink, validator, logger, driverFactory, nil, domain.LineContext{})
}

// NewWithStores is NewWithDrivers with the drivers of the claim check's store.
func NewWithStores(
	sink domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	driverFactory driver.Factory[contract.PublisherDriver],
	storeFactory driver.Factory[objectstorage.Driver],
) (*Sink, error) {
	return newSink(sink, validator, logger, driverFactory, storeFactory, domain.LineContext{})
}
