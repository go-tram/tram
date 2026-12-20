// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package domain

// LinePlanAction describes what an upsert of a line spec would do.
type LinePlanAction string

const (
	// LinePlanActionNoop means the line is unchanged, nothing would
	// happen.
	LinePlanActionNoop LinePlanAction = "noop"
	// LinePlanActionHotSwap means the source is unchanged and keeps running;
	// the stages and sinks that changed are replaced below it, the others
	// keep running with their state.
	LinePlanActionHotSwap LinePlanAction = "hot_swap"
	// LinePlanActionRebuild means the line is new, stopped, or its source
	// changed: it is stopped and rebuilt completely.
	LinePlanActionRebuild LinePlanAction = "rebuild"
)

// LinePlan is the plan of an upsert, computed by a dry run: what applying
// the spec would do, without changing the running line. Node names are
// unique within a line.
type LinePlan struct {
	Line   string
	Action LinePlanAction
	// SourceReplaced is true when the action is a rebuild of an existing
	// line with another source.
	SourceReplaced bool
	// CreatedNodes are the stages and sinks that would be created, by name;
	// on a hot swap, the new and changed ones.
	CreatedNodes []string
	// StoppedNodes are the stages and sinks that would be stopped, by name;
	// on a hot swap, the changed and removed ones.
	StoppedNodes []string
}
