// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package objectstorage writes OTLP signal groups as objects to the storage
// chosen by its `driver`, e.g. an S3 bucket.
package objectstorage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/go-playground/validator/v10"
	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/go-tram/tram/internal/adapters/celentry"
	"github.com/go-tram/tram/internal/adapters/compression"
	"github.com/go-tram/tram/internal/adapters/driver"
	contract "github.com/go-tram/tram/internal/adapters/objectstorage"
	"github.com/go-tram/tram/internal/adapters/objectstorage/drivers"
	"github.com/go-tram/tram/internal/adapters/sink/base"
	"github.com/go-tram/tram/internal/core/domain"
)

const (
	Type = "object_storage"

	defaultExtension = "pb"
	defaultTimeout   = 5 * time.Second
	protobufType     = "application/x-protobuf"

	// Bounds the uploads of one event that run at the same time, e.g. one per
	// prefix group of an object_key expression.
	maxConcurrentUploads = 16
)

type object struct {
	key     string
	signal  domain.Signal
	payload proto.Message
	data    []byte
}

type Sink struct {
	*base.Sink[Spec]

	store        contract.Store
	destinations celentry.Programs
	logger       *slog.Logger
	timeout      time.Duration
}

func New(
	spec domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	line domain.LineContext,
) (*Sink, error) {
	return newSink(spec, validator, logger, drivers.NewFactory(validator), line)
}

// newSink is [New] with the drivers to resolve the spec's `driver` from, so
// tests can inject an in-memory store; see export_test.go.
func newSink(
	spec domain.SinkSpec,
	validator *validator.Validate,
	logger *slog.Logger,
	driverFactory driver.Factory[contract.Driver],
	line domain.LineContext,
) (*Sink, error) {
	generic, opts, drv, err := driver.Split(spec.Spec, driverFactory)
	if err != nil {
		return nil, fmt.Errorf("invalid object storage sink spec: %w", err)
	}
	baseSink, err := base.New[Spec](spec.Name, spec.From, generic, validator)
	if err != nil {
		return nil, fmt.Errorf("invalid object storage sink spec: %w", err)
	}

	config := baseSink.Spec()
	extension := strings.TrimPrefix(config.FilenameExtension, ".")
	switch {
	case config.FilenameExtension == "":
		config.FilenameExtension = defaultExtension
	case extension == "" || strings.ContainsAny(extension, `/\\`) || strings.TrimSpace(extension) != extension:
		return nil, fmt.Errorf("invalid filename_extension %q", config.FilenameExtension)
	default:
		config.FilenameExtension = extension
	}
	timeout, err := parseTimeout(config.Timeout)
	if err != nil {
		return nil, err
	}
	keys := config.ObjectKey
	destinations, err := celentry.Compile(celentry.Expressions{
		Logs: keys.Logs, Metrics: keys.Metrics, Traces: keys.Traces,
	})
	if err != nil {
		return nil, fmt.Errorf("invalid object_key expression: %w", err)
	}

	store, err := drv.NewStore(opts)
	if err != nil {
		return nil, err
	}
	store = contract.WithMetrics(store, contract.NewGroups(otel.GetMeterProvider(), spec.Metrics),
		line, spec.Name, contract.SinkNames())
	return &Sink{
		Sink: baseSink, store: store, destinations: destinations,
		logger: logger.With(slog.String("sink", spec.Name)), timeout: timeout,
	}, nil
}

func parseTimeout(raw string) (time.Duration, error) {
	if raw == "" {
		return defaultTimeout, nil
	}
	timeout, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid timeout: %w", err)
	}
	if timeout < 0 {
		return 0, fmt.Errorf("invalid timeout: %s is negative", raw)
	}
	return timeout, nil
}

func (s *Sink) Notify(ctx context.Context, event *domain.Event) error {
	if event == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	objects, err := s.partition(event, celentry.WithCapturedAt(time.Now()))
	if err != nil {
		s.logger.WarnContext(ctx, "Could not resolve object key, rejecting event", slog.Any("error", err))
		return domain.Rejectf("could not resolve object key: %w", err)
	}
	// Check and encode every group before uploading any of them.
	if err = s.prepareObjects(objects); err != nil {
		return domain.Reject(err)
	}
	return s.uploadAll(ctx, objects)
}

// uploadAll uploads the objects concurrently. A temporary failure wins over a rejection, so the
// event is retried; the store rejects the same object again once the temporary failures are gone.
func (s *Sink) uploadAll(ctx context.Context, objects []object) error {
	var mu sync.Mutex
	var transient, rejected []error
	var group errgroup.Group
	group.SetLimit(maxConcurrentUploads)
	for _, object := range objects {
		group.Go(func() error {
			err := s.upload(ctx, object)
			if err == nil {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			if errors.Is(err, contract.ErrRejected) {
				rejected = append(
					rejected,
					domain.Rejectf("upload %s object: %w", object.signal, err),
				)
			} else {
				transient = append(transient, fmt.Errorf("upload %s object: %w", object.signal, err))
			}
			return nil
		})
	}
	_ = group.Wait()

	if len(transient) > 0 {
		if len(rejected) > 0 {
			s.logger.WarnContext(ctx, "Store rejected objects; retrying the event because other uploads failed",
				slog.Any("rejected", errors.Join(rejected...)))
		}
		return errors.Join(transient...)
	}
	if len(rejected) > 0 {
		s.logger.WarnContext(
			ctx,
			"Store rejected objects, rejecting event",
			slog.Any("error", errors.Join(rejected...)),
		)
	}
	return errors.Join(rejected...)
}

func (s *Sink) prepareObjects(objects []object) error {
	keys := make(map[string]domain.Signal, len(objects))
	for i := range objects {
		part := &objects[i]
		if err := s.store.CheckKey(part.key); err != nil {
			return fmt.Errorf("invalid %s object key: %w", part.signal, err)
		}
		if previous, found := keys[part.key]; found {
			return fmt.Errorf("%s and %s resolve to the same object key %q", previous, part.signal, part.key)
		}
		keys[part.key] = part.signal
		data, err := proto.Marshal(part.payload)
		if err != nil {
			return fmt.Errorf("marshal %s object: %w", part.signal, err)
		}
		part.data = data
	}
	return nil
}

func (s *Sink) partition(event *domain.Event, capturedAt celentry.Option) ([]object, error) {
	var objects []object
	if event.Logs != nil && s.Spec().ObjectKey.Logs != "" {
		key := celentry.LogKey(s.destinations.Logs, celentry.String, capturedAt)
		parts, err := domain.PartitionLogs(event.Logs, key)
		if err != nil {
			return nil, fmt.Errorf("logs: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalLogs, payload: part.Data,
			})
		}
	}
	if event.Metrics != nil && s.Spec().ObjectKey.Metrics != "" {
		key := celentry.MetricKey(s.destinations.Metrics, celentry.String, capturedAt)
		parts, err := domain.PartitionMetrics(event.Metrics, key)
		if err != nil {
			return nil, fmt.Errorf("metrics: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalMetrics, payload: part.Data,
			})
		}
	}
	if event.Traces != nil && s.Spec().ObjectKey.Traces != "" {
		key := celentry.SpanKey(s.destinations.Traces, celentry.String, capturedAt)
		parts, err := domain.PartitionSpans(event.Traces, key)
		if err != nil {
			return nil, fmt.Errorf("traces: %w", err)
		}
		for _, part := range parts {
			objects = append(objects, object{
				key: s.objectName(part.Key), signal: domain.SignalTraces, payload: part.Data,
			})
		}
	}
	return objects, nil
}

func (s *Sink) upload(ctx context.Context, object object) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	contentEncoding := ""
	if method := s.Spec().Compression; compression.Known(method) {
		compress, err := compression.StorageCompressor(method)
		if err != nil {
			return fmt.Errorf("compress object: %w", err)
		}
		data, err := compress(object.data)
		if err != nil {
			return fmt.Errorf("compress object: %w", err)
		}
		object.data = data
		contentEncoding = method
	}

	if s.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}
	if err := s.store.Put(ctx, contract.Object{
		Key: object.key, Body: object.data, ContentType: protobufType, ContentEncoding: contentEncoding,
	}); err != nil {
		return err
	}
	s.logger.DebugContext(ctx, "Uploaded OTLP object",
		slog.String("key", object.key), slog.String("signal", string(object.signal)),
		slog.Int("bytes", len(object.data)))
	return nil
}

func (s *Sink) objectName(prefix string) string {
	name := prefix
	if appendUUID := s.Spec().FilenameAppendUUID; appendUUID == nil || *appendUUID {
		name += uuid.NewV7().String()
	}
	if name != "" {
		name += "."
	}
	name += s.Spec().FilenameExtension
	switch s.Spec().Compression {
	case compression.Gzip:
		name += ".gz"
	case compression.Zstd:
		name += ".zst"
	}
	return name
}

func (s *Sink) Stop() error {
	return s.store.Close()
}
