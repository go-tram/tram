// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package api

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"

	"buf.build/go/protovalidate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/go-tram/tram/internal/core/domain"
	"github.com/go-tram/tram/internal/ports"
	v1 "github.com/go-tram/tram/pkg/gen/go/tram/v1"
)

type lineServer struct {
	v1.UnimplementedLineServiceServer

	core   ports.Core
	logger *slog.Logger
}

func (s lineServer) PutLine(ctx context.Context, req *v1.PutLineRequest) (*v1.PutLineResponse, error) {
	if err := protovalidate.Validate(req); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	lineSpec := pbLineToLineSpec(req.GetLine())

	if req.GetDryRun() {
		plan, err := s.core.PlanLine(ctx, lineSpec, lineSpec)
		if err != nil {
			return nil, s.statusOf(ctx, err)
		}
		return &v1.PutLineResponse{
			Line: lineSpecToPBLine(lineSpec),
			Plan: linePlanToPB(plan),
		}, nil
	}

	line, err := s.core.UpsertLine(ctx, lineSpec)
	if err != nil {
		return nil, s.statusOf(ctx, err)
	}

	return &v1.PutLineResponse{
		Line: lineSpecToPBLine(*line),
	}, nil
}
func (s lineServer) GetLine(ctx context.Context, req *v1.GetLineRequest) (*v1.GetLineResponse, error) {
	line, err := s.core.GetLine(ctx, req.GetName())
	if err != nil {
		return nil, s.statusOf(ctx, err)
	}
	return &v1.GetLineResponse{
		Line: lineSpecToPBLine(*line),
	}, nil
}

func (s lineServer) DeleteLine(ctx context.Context, req *v1.DeleteLineRequest) (*v1.DeleteLineResponse, error) {
	if err := s.core.DeleteLine(ctx, req.GetName()); err != nil {
		return nil, s.statusOf(ctx, err)
	}
	return &v1.DeleteLineResponse{}, nil
}

func (s lineServer) ListLines(ctx context.Context, _ *v1.ListLinesRequest) (*v1.ListLinesResponse, error) {
	lines, err := s.core.GetLines(ctx)
	if err != nil {
		return nil, s.statusOf(ctx, err)
	}
	slices.SortFunc(lines, func(a, b domain.LineSpec) int { return strings.Compare(a.Name, b.Name) })
	return &v1.ListLinesResponse{Lines: mmap(lines, lineSpecToPBLine)}, nil
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, domain.ErrLineNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, domain.ErrLineBuildFailed):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, domain.ErrCoreClosed):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func (s lineServer) statusOf(ctx context.Context, err error) error {
	st := toStatus(err)
	if status.Code(st) == codes.Internal {
		s.logger.ErrorContext(ctx, "Could not handle API request", slog.Any("error", err))
	}
	return st
}
