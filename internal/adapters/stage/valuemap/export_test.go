// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package valuemap

import (
	"log/slog"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel/metric"

	"github.com/go-tram/tram/internal/adapters/driver"
	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
)

// NewWithDrivers is [New] with the table drivers the tests inject.
func NewWithDrivers(
	stage domain.StageSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	provider metric.MeterProvider,
	stream domain.StreamContext,
	driverFactory driver.Factory[table.Driver],
) (*ValueMap, error) {
	return newValueMap(stage, validator, logger, provider, stream, driverFactory)
}
