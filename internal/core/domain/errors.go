// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

import (
	"errors"
	"fmt"
)

var (
	ErrStageDuplicate       = errors.New("stage name used twice")
	ErrStageInvalidFrom     = errors.New("stage from is unknown to line")
	ErrSinkDuplicate        = errors.New("sink name used twice")
	ErrSinkInvalidFrom      = errors.New("sink from is unknown to line")
	ErrGraphNotTree         = errors.New("line is not a Tree")
	ErrGraphNotConnected    = errors.New("line is not a connected graph")
	ErrGraphLeafNotSink     = errors.New("line has a leaf that is not a sink")
	ErrGraphSinkHasChildren = errors.New("line has a sink that has children")
	ErrGraphHasNoRoot       = errors.New("line has no root")
	ErrInvalidLineSpec      = errors.New("line spec is invalid")
	ErrInvalidSourceType    = errors.New("source type is invalid")
	ErrInvalidStageType     = errors.New("stage type is invalid")
	ErrInvalidSinkType      = errors.New("sink type is invalid")
	ErrLineWireStages       = errors.New("cannot wire stage")
	ErrLineWireSinks        = errors.New("cannot wire sink")
	ErrLineNotFound         = errors.New("line not found")
	ErrInvalidLineName      = errors.New("line name is invalid")
	ErrInvalidMetricLabels  = errors.New("metric labels are invalid")
	ErrInvalidMetricGroups  = errors.New("metric groups are invalid")
	ErrLineStopFailed       = errors.New("line stop failed")
	ErrLineWireFailed       = errors.New("line wire failed")
	ErrLineBuildFailed      = errors.New("line build failed")
	ErrCoreClosed           = errors.New("core closed")
	ErrNodeNotSource        = errors.New("node is not a source")
	ErrNodeNotStage         = errors.New("node is not a stage")
	ErrNodeNotSink          = errors.New("node is not a sink")
	ErrNodeNotObserver      = errors.New("node is not an observer")
	ErrNodeNotSubscriber    = errors.New("node is not a subscriber")
	ErrPortUnavailable      = errors.New("port unavailable")
	ErrEventRejected        = errors.New("event rejected")
	ErrComponentNotFound    = errors.New("component not found")
	ErrInvalidTapOptions    = errors.New("tap options are invalid")
)

// Reject marks err as the reason an event is rejected: retrying it cannot
// succeed, so it is dropped instead of retried. err must not be nil.
func Reject(err error) error {
	return fmt.Errorf("%w: %w", ErrEventRejected, err)
}

// Rejectf is Reject with an error formatted like [fmt.Errorf].
func Rejectf(format string, args ...any) error {
	return Reject(fmt.Errorf(format, args...))
}
