// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/go-tram/tram/internal/core/domain"
)

func newTree(spec domain.LineSpec) (*domain.Tree, error) {
	if err := domain.ValidateMetricLabels(spec.Metrics.Labels); err != nil {
		return nil, err
	}
	tree, err := domain.NewTree(spec)
	if err != nil {
		return nil, err
	}

	if !tree.IsTree() {
		return nil, domain.ErrGraphNotTree
	}

	if !tree.IsConnected() {
		return nil, domain.ErrGraphNotConnected
	}

	for _, node := range tree.LeafNodes() {
		if node.Kind != domain.KindSink {
			return nil, errors.Join(domain.ErrInvalidLineSpec, domain.ErrGraphLeafNotSink)
		}
	}

	for _, node := range tree.Map() {
		if node.Kind == domain.KindSink && len(node.Children) != 0 {
			return nil, errors.Join(domain.ErrInvalidLineSpec, domain.ErrGraphSinkHasChildren)
		}
	}

	return tree, nil
}

func (c *Core) buildLine(tree *domain.Tree) error {
	err := c.createAll(tree)
	if err == nil {
		err = checkHoldTimes(tree)
	}
	if err == nil {
		err = c.wire(tree, true)
	}
	if err != nil {
		c.stopUnbuilt(tree, true, nil)
	}
	return err
}

func (c *Core) createAll(tree *domain.Tree) error {
	spec := tree.Spec
	source, err := c.sourceFactory.New(spec.Source, lineContext(spec))
	if err != nil {
		return invalidSpec(spec.Source.Name, err)
	}
	if err = tree.Root().AddSource(source); err != nil {
		return invalidSpec(spec.Source.Name, err)
	}
	return c.createReceivers(tree, nil)
}

// stopUnbuilt stops the components created for tree, but not those in kept,
// which it took over from a running line.
func (c *Core) stopUnbuilt(tree *domain.Tree, includeSource bool, kept map[string]bool) {
	if err := stopNodes(tree, includeSource, kept); err != nil {
		c.logger.ErrorContext(c.ctx, "Could not stop components of unbuilt line",
			slog.String("line", tree.Spec.Name), slog.Any("error", err))
	}
}

// createReceivers creates the stages and sinks of tree but those in kept.
func (c *Core) createReceivers(tree *domain.Tree, kept map[string]bool) error {
	for _, stageSpec := range tree.Spec.Stages {
		if kept[stageSpec.Name] {
			continue
		}
		stage, err := c.stageFactory.New(stageSpec, lineContext(tree.Spec))
		if err != nil {
			return invalidSpec(stageSpec.Name, err)
		}
		if err = tree.GetNode(stageSpec.Name).AddStage(stage); err != nil {
			return invalidSpec(stageSpec.Name, err)
		}
	}

	for _, sinkSpec := range tree.Spec.Sinks {
		if kept[sinkSpec.Name] {
			continue
		}
		sink, err := c.sinkFactory.New(sinkSpec, lineContext(tree.Spec))
		if err != nil {
			return invalidSpec(sinkSpec.Name, err)
		}
		if err = tree.GetNode(sinkSpec.Name).AddSink(sink); err != nil {
			return invalidSpec(sinkSpec.Name, err)
		}
	}
	return nil
}

func (c *Core) wire(tree *domain.Tree, includeRoot bool) error {
	root := tree.Root()
	for _, node := range tree.Map() {
		if node == root || len(node.Children) == 0 {
			continue
		}
		observer, err := node.GetObserver()
		if err != nil {
			return err
		}
		subscriber, err := c.fanoutOf(tree, node)
		if err != nil {
			return err
		}
		if err = observer.Subscribe(subscriber); err != nil {
			return err
		}
	}
	if !includeRoot {
		return nil
	}

	source, err := root.GetObserver()
	if err != nil {
		return err
	}
	subscriber, err := c.sourceSubscriber(tree)
	if err != nil {
		return err
	}
	return source.Subscribe(subscriber)
}

func (c *Core) subscriber(tree *domain.Tree, node *domain.Node) (domain.Subscriber, error) {
	subscriber, err := node.GetSubscriber()
	if err != nil {
		return nil, err
	}
	return c.metrics.instrument(tree.Spec, node, subscriber), nil
}

func (c *Core) fanoutOf(tree *domain.Tree, node *domain.Node) (*fanout, error) {
	children := make([]domain.Subscriber, 0, len(node.Children))
	sinks := make([]string, 0, len(node.Children))
	for _, child := range node.Children {
		subscriber, err := c.subscriber(tree, child)
		if err != nil {
			return nil, err
		}
		children = append(children, subscriber)
		sink := ""
		if child.Kind == domain.KindSink {
			sink = child.Name
		}
		sinks = append(sinks, sink)
	}
	return &fanout{
		name:     node.Name,
		children: children,
		out:      c.metrics.output(tree.Spec, node),
		line:     tree.Spec.Name,
		kind:     node.Kind,
		sinks:    sinks,
		taps:     c.taps,
	}, nil
}

func (c *Core) sourceSubscriber(tree *domain.Tree) (domain.Subscriber, error) {
	root := tree.Root()
	f, err := c.fanoutOf(tree, root)
	if err != nil {
		return nil, err
	}
	return c.metrics.instrument(tree.Spec, root, f), nil
}

// replaceReceivers builds the stages and sinks of tree that changed on the
// running source of old, takes over the instances of the unchanged ones with
// their state, and returns the line that replaces old. Nothing is switched
// until every new component was built; then the stages and the source get
// their new subscribers, the lowest first, and only the replaced and removed
// components of old are stopped.
func (c *Core) replaceReceivers(old *line, tree *domain.Tree, spec domain.LineSpec) (*line, error) {
	source, err := old.tree.Root().GetSource()
	if err != nil {
		return nil, err
	}
	if err = tree.Root().AddSource(source); err != nil {
		return nil, err
	}
	kept := adoptUnchanged(old.tree, tree)
	err = c.createReceivers(tree, kept)
	if err == nil {
		err = checkHoldTimes(tree)
	}
	var plan []rewiring
	if err == nil {
		plan, err = c.rewirings(tree)
	}
	if err != nil {
		c.stopUnbuilt(tree, false, kept)
		return nil, err
	}

	for _, r := range plan {
		r.observer.SetSubscribers([]domain.Subscriber{r.subscriber})
	}
	if err = stopNodes(old.tree, false, kept); err != nil {
		c.logger.ErrorContext(c.ctx, "Could not cleanly stop replaced components of line",
			slog.String("line", tree.Spec.Name), slog.Any("error", err))
	}

	return &line{tree: tree, spec: spec, done: old.done}, nil
}

// unchangedNodes returns the names of the stages and sinks with the same
// spec in old and updated. Components label their own metrics with the
// Line's labels when they are created, so with those changed, none is
// unchanged. The node metrics are recorded by the core around every node and
// follow a change without replacing it.
func unchangedNodes(old, updated domain.LineSpec) map[string]bool {
	unchanged := map[string]bool{}
	if !maps.Equal(old.Metrics.Labels, updated.Metrics.Labels) {
		return unchanged
	}
	stages := map[string]domain.StageSpec{}
	for _, stage := range old.Stages {
		stages[stage.Name] = stage
	}
	for _, stage := range updated.Stages {
		if before, ok := stages[stage.Name]; ok && before.Equal(stage) {
			unchanged[stage.Name] = true
		}
	}
	sinks := map[string]domain.SinkSpec{}
	for _, sink := range old.Sinks {
		sinks[sink.Name] = sink
	}
	for _, sink := range updated.Sinks {
		if before, ok := sinks[sink.Name]; ok && before.Equal(sink) {
			unchanged[sink.Name] = true
		}
	}
	return unchanged
}

// adoptUnchanged puts the running instances of the unchanged stages and
// sinks of old into tree and returns their names.
func adoptUnchanged(old, tree *domain.Tree) map[string]bool {
	kept := unchangedNodes(old.Spec, tree.Spec)
	for name := range kept {
		tree.GetNode(name).Processor = old.GetNode(name).Processor
	}
	return kept
}

// rewiring is the subscriber an observer of a swapped line sends to.
type rewiring struct {
	observer   domain.Observer
	subscriber domain.Subscriber
}

// rewirings returns the subscriber of every stage of tree with children and
// of its source, the lowest stages first: a stage is switched only once the
// stages it sends to are.
func (c *Core) rewirings(tree *domain.Tree) ([]rewiring, error) {
	root := tree.Root()
	var order []*domain.Node
	queue := []*domain.Node{root}
	for len(queue) > 0 {
		node := queue[0]
		queue = append(queue[1:], node.Children...)
		if len(node.Children) > 0 {
			order = append(order, node)
		}
	}
	slices.Reverse(order)

	out := make([]rewiring, 0, len(order))
	for _, node := range order {
		observer, err := node.GetObserver()
		if err != nil {
			return nil, err
		}
		var subscriber domain.Subscriber
		if node == root {
			subscriber, err = c.sourceSubscriber(tree)
		} else {
			subscriber, err = c.fanoutOf(tree, node)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, rewiring{observer: observer, subscriber: subscriber})
	}
	return out, nil
}

// runLine runs the source of tree and returns its line, which the caller
// registers under the lock of the line's name.
func (c *Core) runLine(tree *domain.Tree, spec domain.LineSpec, restarts int) *line {
	readyCtx, cancelReady := context.WithCancel(c.ctx)
	s := &line{
		tree:        tree,
		spec:        spec,
		done:        make(chan struct{}),
		cancelReady: cancelReady,
	}

	c.wg.Go(func() {
		defer cancelReady()
		started := time.Now()
		c.runSource(readyCtx, tree)
		close(s.done)

		if time.Since(started) >= c.maxRestartDelay {
			restarts = 0
		}
		c.scheduleRestart(tree.Spec.Name, s.done, restarts)
	})
	return s
}

func (c *Core) runSource(readyCtx context.Context, tree *domain.Tree) {
	c.logger.InfoContext(c.ctx, "Running line", slog.String("line", tree.Spec.Name))
	source, err := tree.Root().GetSource()
	if err != nil {
		c.logger.ErrorContext(c.ctx, "Could not get source of line",
			slog.String("line", tree.Spec.Name), slog.Any("error", err))
		return
	}
	if err = awaitReady(readyCtx, tree); err != nil {
		if readyCtx.Err() != nil {
			return // stopped, or the core closed, before it was ready
		}
		c.logger.ErrorContext(c.ctx, "Line is not ready to run",
			slog.String("line", tree.Spec.Name), slog.Any("error", err))
		return
	}
	if err = source.Run(c.ctx); err != nil {
		c.logger.ErrorContext(c.ctx, "Line stopped with an error",
			slog.String("line", tree.Spec.Name), slog.Any("error", err))
	}
}

func (c *Core) scheduleRestart(name string, done chan struct{}, restarts int) {
	if c.ctx.Err() != nil {
		return
	}
	time.AfterFunc(c.restartDelay(restarts), func() {
		c.restartLine(name, done, restarts+1)
	})
}

func (c *Core) restartDelay(restarts int) time.Duration {
	delay := c.minRestartDelay
	for range restarts {
		delay *= 2
		if delay >= c.maxRestartDelay {
			return c.maxRestartDelay
		}
	}
	return delay
}

func (c *Core) restartLine(name string, done chan struct{}, restarts int) {
	if !c.begin() {
		return
	}
	defer c.ops.Done()
	unlock := c.lockName(name)
	defer unlock()

	// The line may have been replaced or deleted meanwhile.
	old, exists := c.lookup(name)
	if !exists || old.done != done {
		return
	}

	c.logger.WarnContext(c.ctx, "Restarting line whose source stopped",
		slog.String("line", name), slog.Int("restart", restarts))
	if err := c.stopLine(old); err != nil {
		c.logger.ErrorContext(c.ctx, "Could not cleanly stop line",
			slog.String("line", name), slog.Any("error", err))
	}

	tree, err := newTree(old.tree.Spec)
	if err == nil {
		err = c.buildLine(tree)
	}
	if err != nil {
		c.logger.ErrorContext(c.ctx, "Could not restart line",
			slog.String("line", name), slog.Any("error", err))
		c.scheduleRestart(name, done, restarts)
		return
	}
	c.replace(name, c.runLine(tree, old.spec, restarts))
}

// restoreLine builds and runs the line of a failed update again and
// returns it, or nil if that fails too.
func (c *Core) restoreLine(resolved, spec domain.LineSpec) *line {
	tree, err := newTree(resolved)
	if err == nil {
		err = c.buildLine(tree)
	}
	if err != nil {
		c.logger.ErrorContext(c.ctx, "Could not restore line after failed update, retrying later",
			slog.String("line", spec.Name), slog.Any("error", err))
		return nil
	}
	if resolved.Suspended {
		return &line{tree: tree, spec: spec}
	}
	return c.runLine(tree, spec, 0)
}

func (c *Core) stopLine(s *line) error {
	if s.stopped {
		return nil
	}
	s.stopped = true

	source, err := s.tree.Root().GetSource()
	if err != nil {
		return errors.Join(domain.ErrLineStopFailed, err)
	}

	var errs []error
	if s.cancelReady != nil {
		s.cancelReady()
	}
	if err = source.Stop(); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", source.Name(), err))
	}
	if s.done != nil {
		<-s.done
	}

	if err = stopNodes(s.tree, false, nil); err != nil {
		errs = append(errs, err)
	}

	if len(errs) > 0 {
		return errors.Join(append([]error{domain.ErrLineStopFailed}, errs...)...)
	}
	return nil
}

// stopNodes stops every created stage and sink of tree but those in skip,
// and the source if includeSource is set. Nodes are stopped top-down, so a
// stage that still holds events (like a batch) can flush them to children
// that are running.
func stopNodes(tree *domain.Tree, includeSource bool, skip map[string]bool) error {
	var errs []error
	queue := []*domain.Node{tree.Root()}
	for len(queue) > 0 {
		node := queue[0]
		queue = append(queue[1:], node.Children...)

		if (node.Kind == domain.KindSource && !includeSource) || skip[node.Name] {
			continue
		}
		stoppable, ok := node.Processor.(domain.Stoppable)
		if !ok {
			continue
		}
		if err := stoppable.Stop(); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", node.Name, err))
		}
	}
	return errors.Join(errs...)
}

// invalidSpec reports that the spec of the named node is invalid.
func invalidSpec(name string, err error) error {
	return errors.Join(fmt.Errorf("%w: %s", domain.ErrInvalidLineSpec, name), err)
}

// lineContext is what the factories pass on to the components of spec.
func lineContext(spec domain.LineSpec) domain.LineContext {
	return domain.LineContext{Name: spec.Name, Metrics: spec.Metrics}
}

// awaitReady waits for every node of tree that prepares before the source
// runs, see [domain.Readier]. The nodes prepare at the same time.
func awaitReady(ctx context.Context, tree *domain.Tree) error {
	var readiers []domain.Readier
	for _, node := range tree.Map() {
		if readier, ok := node.Processor.(domain.Readier); ok {
			readiers = append(readiers, readier)
		}
	}
	errs := make([]error, len(readiers))
	var wg sync.WaitGroup
	for i, readier := range readiers {
		wg.Go(func() { errs[i] = readier.Ready(ctx) })
	}
	wg.Wait()
	return errors.Join(errs...)
}
