// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

// Package natskv is the nats_kv driver of the value map stage: the table is a
// NATS JetStream key-value bucket with one key per pair of source and target
// value, <prefix>.<source value>.<target value>. The driver keeps a copy of
// the bucket in memory with a key watcher, so every change, also a deletion,
// applies at once, and reloads it completely at every resync and after every
// reconnect. While NATS cannot be reached, the stage keeps using the last
// copy.
package natskv

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-playground/validator/v10"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/go-tram/tram/internal/adapters/stage/valuemap/table"
	"github.com/go-tram/tram/internal/core/domain"
)

const Name = "nats_kv"

const (
	defaultResync = 10 * time.Minute
	// retryWait is how long the driver waits after a failed watch before it
	// tries again; the connection itself reconnects on its own.
	retryWait = 2 * time.Second
	// Jitter spreads the reconnects of the many connections a Tram replica has,
	// as in the NATS broker driver.
	reconnectWait      = 2 * time.Second
	reconnectJitter    = time.Second
	reconnectJitterTLS = 2 * time.Second
)

var (
	// ErrInvalidResync is a resync that is no positive duration.
	ErrInvalidResync = errors.New("invalid resync")
	// ErrInvalidPrefix is a prefix that is no valid part of a NATS subject.
	ErrInvalidPrefix = errors.New("invalid prefix")
	// errResync ends a watch so the next one reloads the bucket.
	errResync = errors.New("resync")
)

// Spec holds the options of the nats_kv driver.
type Spec struct {
	// URL of the NATS server, e.g. `nats://nats:4222`.
	URL string `json:"url" validate:"required"`
	// Key-value bucket that holds the table. TRAM only reads it; create it and
	// write the keys outside TRAM.
	Bucket string `json:"bucket" validate:"required"`
	// Keys of the table are `<prefix>.<source value>.<target value>`; without a
	// prefix, `<source value>.<target value>`. The source value ends at the first
	// dot after the prefix, so target values may contain dots, source values may
	// not. Keys of another form are skipped. The KV value of a key is ignored.
	Prefix string `json:"prefix,omitempty"`
	// Interval of complete reloads of the bucket, a safety net for changes the
	// watcher missed; every reconnect reloads as well.
	Resync string `json:"resync,omitempty" default:"10m"`
}

// Driver opens tables kept in NATS key-value buckets.
type Driver struct {
	validator *validator.Validate
}

var _ table.Driver = (*Driver)(nil)

func New(validator *validator.Validate) *Driver {
	return &Driver{validator: validator}
}

// Open validates the options; the table connects to NATS when it is started.
func (d *Driver) Open(opts map[string]any, logger *slog.Logger) (table.Table, error) {
	spec, err := domain.ParseSpec(opts, new(Spec))
	if err != nil {
		return nil, err
	}
	if err = d.validator.Struct(spec); err != nil {
		return nil, err
	}
	resync := defaultResync
	if spec.Resync != "" {
		resync, err = time.ParseDuration(spec.Resync)
		if err != nil || resync <= 0 {
			return nil, fmt.Errorf("%w: %q", ErrInvalidResync, spec.Resync)
		}
	}
	if strings.ContainsAny(spec.Prefix, "*> \t") || strings.HasPrefix(spec.Prefix, ".") ||
		strings.HasSuffix(spec.Prefix, ".") || strings.Contains(spec.Prefix, "..") {
		return nil, fmt.Errorf("%w: %q", ErrInvalidPrefix, spec.Prefix)
	}

	filter := ">"
	keyPrefix := ""
	if spec.Prefix != "" {
		filter = spec.Prefix + ".>"
		keyPrefix = spec.Prefix + "."
	}
	return &kvTable{
		spec:      *spec,
		filter:    filter,
		keyPrefix: keyPrefix,
		resync:    resync,
		logger:    logger.With(slog.String("bucket", spec.Bucket)),
		ready:     make(chan struct{}),
		reconnect: make(chan struct{}, 1),
		entries:   map[string][]string{},
	}, nil
}

type kvTable struct {
	spec      Spec
	filter    string
	keyPrefix string
	resync    time.Duration
	logger    *slog.Logger

	ready     chan struct{}
	readyOnce sync.Once
	// reconnect asks the running watch to end, so the next one reloads what
	// changed while NATS could not be reached.
	reconnect chan struct{}

	startOnce sync.Once
	cancel    context.CancelFunc
	done      chan struct{}
	conn      atomic.Pointer[nats.Conn]

	mu      sync.RWMutex
	entries map[string][]string
	values  int
	// watching is true while a watch has loaded the bucket and applies its
	// changes, so the copy is current as long as the connection holds.
	watching atomic.Bool
	synced   atomic.Int64

	puts, deletes, resyncs atomic.Int64
}

func (t *kvTable) Start() {
	t.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		t.cancel = cancel
		t.done = make(chan struct{})
		go t.run(ctx)
	})
}

func (t *kvTable) Ready() <-chan struct{} { return t.ready }

func (t *kvTable) Lookup(key string) ([]string, bool) {
	t.mu.RLock()
	values := t.entries[key]
	t.mu.RUnlock()
	return values, len(values) > 0
}

func (t *kvTable) Stats() table.Stats {
	nc := t.conn.Load()
	connected := nc != nil && nc.IsConnected()
	if connected && t.watching.Load() {
		t.synced.Store(time.Now().UnixNano())
	}
	var synced time.Time
	if at := t.synced.Load(); at != 0 {
		synced = time.Unix(0, at)
	}
	t.mu.RLock()
	keys, values := len(t.entries), t.values
	t.mu.RUnlock()
	return table.Stats{
		Keys:      keys,
		Values:    values,
		Synced:    synced,
		Connected: connected,
		Puts:      t.puts.Load(),
		Deletes:   t.deletes.Load(),
		Resyncs:   t.resyncs.Load(),
	}
}

func (t *kvTable) Close() error {
	t.startOnce.Do(func() {}) // a table closed before it started never starts
	if t.cancel == nil {
		return nil
	}
	t.cancel()
	<-t.done
	return nil
}

func (t *kvTable) run(ctx context.Context) {
	defer close(t.done)

	nc, err := nats.Connect(t.spec.URL,
		nats.Name("tram value_map "+t.spec.Bucket),
		// The first connect is retried like a lost connection, so a stage can
		// start while NATS is not reachable yet.
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(reconnectWait),
		nats.ReconnectJitter(reconnectJitter, reconnectJitterTLS),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			t.logger.WarnContext(ctx, "Disconnected from NATS, keeping the last copy of the table",
				slog.Any("error", err))
		}),
		nats.ReconnectHandler(func(*nats.Conn) {
			t.logger.InfoContext(ctx, "Reconnected to NATS, reloading the table")
			select {
			case t.reconnect <- struct{}{}:
			default:
			}
		}),
	)
	if err != nil {
		t.logger.ErrorContext(ctx, "Could not connect to NATS", slog.Any("error", err))
		return
	}
	t.conn.Store(nc)
	defer nc.Close()

	js, err := jetstream.New(nc)
	if err != nil {
		t.logger.ErrorContext(ctx, "Could not use JetStream", slog.Any("error", err))
		return
	}

	for ctx.Err() == nil {
		err = t.watch(ctx, js)
		t.watching.Store(false)
		if ctx.Err() != nil {
			return
		}
		if !errors.Is(err, errResync) {
			t.logger.WarnContext(ctx, "Watching the table failed, retrying", slog.Any("error", err))
			select {
			case <-ctx.Done():
				return
			case <-time.After(retryWait):
			}
		}
	}
}

// watch loads the bucket into a fresh copy, swaps it in and applies every
// change until the next resync, a reconnect or an error.
func (t *kvTable) watch(ctx context.Context, js jetstream.JetStream) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	kv, err := js.KeyValue(ctx, t.spec.Bucket)
	if err != nil {
		return fmt.Errorf("open bucket %s: %w", t.spec.Bucket, err)
	}
	watcher, err := kv.Watch(ctx, t.filter)
	if err != nil {
		return fmt.Errorf("watch bucket %s: %w", t.spec.Bucket, err)
	}
	defer func() { _ = watcher.Stop() }()

	// A reconnect during the load is covered by the load itself.
	select {
	case <-t.reconnect:
	default:
	}

	fresh, err := t.load(ctx, watcher)
	if err != nil {
		return err
	}
	t.swap(fresh)

	timer := time.NewTimer(t.resync)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return errResync
		case <-t.reconnect:
			return errResync
		case entry, ok := <-watcher.Updates():
			if !ok {
				return errors.New("watcher stopped")
			}
			if entry != nil {
				t.apply(entry)
			}
		}
	}
}

// load reads the initial values of watcher into a fresh copy, until the nil
// entry that ends them.
func (t *kvTable) load(ctx context.Context, watcher jetstream.KeyWatcher) (map[string][]string, error) {
	fresh := map[string][]string{}
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case entry, ok := <-watcher.Updates():
			if !ok {
				return nil, errors.New("watcher stopped while loading")
			}
			if entry == nil {
				return fresh, nil
			}
			t.applyTo(fresh, entry)
		}
	}
}

// swap replaces the copy with a complete one and marks the table ready.
func (t *kvTable) swap(fresh map[string][]string) {
	values := 0
	for _, v := range fresh {
		values += len(v)
	}
	t.mu.Lock()
	t.entries = fresh
	t.values = values
	t.mu.Unlock()

	t.resyncs.Add(1)
	t.watching.Store(true)
	t.synced.Store(time.Now().UnixNano())
	t.readyOnce.Do(func() { close(t.ready) })
	t.logger.Debug("Loaded the table", slog.Int("keys", len(fresh)), slog.Int("values", values))
}

// apply applies a change to the copy in use.
func (t *kvTable) apply(entry jetstream.KeyValueEntry) {
	t.mu.Lock()
	before := len(t.entries[t.sourceOf(entry.Key())])
	t.applyTo(t.entries, entry)
	t.values += len(t.entries[t.sourceOf(entry.Key())]) - before
	t.mu.Unlock()
}

// applyTo adds the pair of a put to entries and removes the pair of a delete
// or purge. The lists are replaced, never changed, so a list a lookup returned
// stays as it was.
func (t *kvTable) applyTo(entries map[string][]string, entry jetstream.KeyValueEntry) {
	source, target, ok := t.split(entry.Key())
	if !ok {
		t.logger.Debug("Skipping a key that is no <source>.<target> pair", slog.String("key", entry.Key()))
		return
	}
	current := entries[source]
	switch entry.Operation() {
	case jetstream.KeyValuePut:
		if slices.Contains(current, target) {
			return
		}
		next := append(slices.Clone(current), target)
		slices.Sort(next)
		entries[source] = next
		t.puts.Add(1)
	case jetstream.KeyValueDelete, jetstream.KeyValuePurge:
		if !slices.Contains(current, target) {
			return
		}
		next := slices.DeleteFunc(slices.Clone(current), func(v string) bool { return v == target })
		if len(next) == 0 {
			delete(entries, source)
		} else {
			entries[source] = next
		}
		t.deletes.Add(1)
	}
}

// split takes a key apart into its source and target value.
func (t *kvTable) split(key string) (string, string, bool) {
	rest, ok := strings.CutPrefix(key, t.keyPrefix)
	if !ok {
		return "", "", false
	}
	source, target, ok := strings.Cut(rest, ".")
	if !ok || source == "" || target == "" {
		return "", "", false
	}
	return source, target, true
}

func (t *kvTable) sourceOf(key string) string {
	source, _, _ := t.split(key)
	return source
}
