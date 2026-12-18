// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package celentry

import (
	"time"

	"cel.dev/cel-go/cel"
	celast "cel.dev/cel-go/common/ast"
	"cel.dev/cel-go/common/types"
	"cel.dev/cel-go/common/types/ref"
	"cel.dev/cel-go/parser"
	"github.com/itchyny/timefmt-go"
)

// Option configures the variables used to resolve a signal key.
type Option func(*Vars)

// WithCapturedAt sets the UTC timestamp used by timefmt(layout). Reuse it
// across key functions to give every signal of an event the same timestamp.
func WithCapturedAt(at time.Time) Option {
	return func(vars *Vars) { vars.now = at.UTC() }
}

func timeFormattingOptions() []cel.EnvOption {
	return []cel.EnvOption{
		cel.Variable(nowVariable, cel.TimestampType),
		cel.Macros(cel.GlobalMacro(
			"timefmt", 1,
			func(helper parser.ExprHelper, _ celast.Expr, args []celast.Expr) (celast.Expr, *cel.Error) {
				return helper.NewCall("timefmt", helper.NewIdent(nowVariable), args[0]), nil
			},
		)),
		cel.Function("timefmt",
			cel.Overload("timefmt_timestamp_string", []*cel.Type{cel.TimestampType, cel.StringType},
				cel.StringType, cel.BinaryBinding(formatTime)),
			cel.Overload("timefmt_unix_nanos_string", []*cel.Type{cel.UintType, cel.StringType},
				cel.StringType, cel.BinaryBinding(formatTime)),
		),
	}
}

func formatTime(value, layout ref.Val) ref.Val {
	var timestamp time.Time
	switch v := value.(type) {
	case types.Timestamp:
		timestamp = v.Time
	case types.Uint:
		// OTLP records carry unsigned Unix nanoseconds. Both the quotient
		// and remainder fit in an int64, even for the largest OTLP timestamp.
		const nanosPerSecond = uint64(time.Second)
		//nolint:gosec // Both conversions are bounded by the division and remainder above.
		timestamp = time.Unix(int64(uint64(v)/nanosPerSecond), int64(uint64(v)%nanosPerSecond))
	default:
		return types.MaybeNoSuchOverloadErr(value)
	}
	format, ok := layout.(types.String)
	if !ok {
		return types.MaybeNoSuchOverloadErr(layout)
	}
	return types.String(timefmt.Format(timestamp.UTC(), string(format)))
}
