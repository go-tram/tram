// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package base

import (
	"context"
	"slices"
	"sync"

	"github.com/go-playground/validator/v10"
	"golang.org/x/sync/errgroup"

	"github.com/go-tram/tram/internal/core/domain"
)

type Stage[T any] struct {
	name        string
	from        string
	subscribers []domain.Subscriber
	mu          sync.RWMutex
	spec        *T
}

func New[T any](name, from string, spec map[string]any, validator *validator.Validate) (*Stage[T], error) {
	parsedSpec, err := domain.ParseSpec(spec, new(T))
	if err != nil {
		return nil, err
	}

	if err = validator.Struct(parsedSpec); err != nil {
		return nil, err
	}

	return &Stage[T]{
		name: name,
		from: from,
		spec: parsedSpec,
	}, nil
}

func (s *Stage[T]) Name() string {
	return s.name
}

func (s *Stage[T]) From() string {
	return s.from
}

func (s *Stage[T]) Spec() *T {
	return s.spec
}

func (s *Stage[T]) Subscribe(c domain.Subscriber) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribers = append(s.subscribers, c)
	return nil
}

// SetSubscribers replaces the subscribers once the events being delivered
// to the old ones have returned.
func (s *Stage[T]) SetSubscribers(subscribers []domain.Subscriber) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subscribers = slices.Clone(subscribers)
}

// NotifySubscribers delivers the event to all subscribers. The read lock is
// held until every subscriber has returned, so SetSubscribers can wait for
// deliveries to the subscribers it replaces.
func (s *Stage[T]) NotifySubscribers(ctx context.Context, event *domain.Event) error {
	p := ctx.Value(domain.ContextKeyPath)
	path, ok := p.(string)
	if !ok {
		path = ""
	}
	path += " -> " + s.Name()
	ctx = context.WithValue(ctx, domain.ContextKeyPath, path)

	s.mu.RLock()
	defer s.mu.RUnlock()

	eg := errgroup.Group{}
	for _, sub := range s.subscribers {
		eg.Go(func() error {
			return sub.Notify(ctx, event)
		})
	}
	if err := eg.Wait(); err != nil {
		return err
	}
	return nil
}

func (s *Stage[T]) Stop() error {
	return nil
}
