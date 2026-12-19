// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequence

import (
	"container/list"
	"sync"
	"time"
)

// Reasons a counter is forgotten.
const (
	evictIdle    = "idle"
	evictMaxKeys = "max_keys"
)

// counter is the state of one key: its epoch and the number its next event
// receives.
type counter struct {
	key   string
	epoch string
	next  int64
	used  time.Time
	elem  *list.Element
	// template is what the close marker of the epoch copies; nil without
	// close markers and for other signals than logs.
	template *logTemplate
}

// ended is an epoch that ended: the number of its close marker, the one
// after its last, and the record the marker copies.
type ended struct {
	epoch    string
	number   int64
	template *logTemplate
}

// assignment is the number one event receives for a key.
type assignment struct {
	epoch  string
	number int64
}

// counters holds a counter per key. A key without a counter, the first time
// or after it was forgotten, gets a new epoch, so a number never repeats
// within an epoch.
type counters struct {
	mu      sync.Mutex
	byKey   map[string]*counter
	recent  *list.List // front: used last
	idleTTL time.Duration
	maxKeys int

	now      func() time.Time
	newEpoch func() string
	// evicted is called, under the lock, with the reason and the epochs of
	// the counters forgotten.
	evicted func(reason string, gone []ended)
}

func newCounters(
	idleTTL time.Duration,
	maxKeys int,
	now func() time.Time,
	newEpoch func() string,
	evicted func(string, []ended),
) *counters {
	return &counters{
		byKey:    map[string]*counter{},
		recent:   list.New(),
		idleTTL:  idleTTL,
		maxKeys:  maxKeys,
		now:      now,
		newEpoch: newEpoch,
		evicted:  evicted,
	}
}

// assign returns the numbers of one event, one per key, in the order of
// keys.
func (c *counters) assign(keys []string) []assignment {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.now()
	c.forgetIdle(now)

	out := make([]assignment, len(keys))
	for i, key := range keys {
		ctr, ok := c.byKey[key]
		if !ok {
			ctr = &counter{key: key, epoch: c.newEpoch(), next: 1}
			ctr.elem = c.recent.PushFront(ctr)
			c.byKey[key] = ctr
		} else {
			c.recent.MoveToFront(ctr.elem)
		}
		out[i] = assignment{epoch: ctr.epoch, number: ctr.next}
		ctr.next++
		ctr.used = now
	}
	c.forgetBeyondMax()
	return out
}

// len returns the number of keys counted.
func (c *counters) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.byKey)
}

// forgetIdle forgets the counters unused for longer than the idle TTL; the
// least recently used are at the back.
func (c *counters) forgetIdle(now time.Time) {
	if c.idleTTL <= 0 {
		return
	}
	var gone []ended
	for e := c.recent.Back(); e != nil; e = c.recent.Back() {
		ctr, ok := e.Value.(*counter)
		if !ok || now.Sub(ctr.used) <= c.idleTTL {
			break
		}
		c.remove(ctr)
		gone = append(gone, ctr.ended())
	}
	if len(gone) > 0 {
		c.evicted(evictIdle, gone)
	}
}

func (c *counters) forgetBeyondMax() {
	if c.maxKeys <= 0 {
		return
	}
	var gone []ended
	for len(c.byKey) > c.maxKeys {
		ctr, ok := c.recent.Back().Value.(*counter)
		if !ok {
			break
		}
		c.remove(ctr)
		gone = append(gone, ctr.ended())
	}
	if len(gone) > 0 {
		c.evicted(evictMaxKeys, gone)
	}
}

func (c *counters) remove(ctr *counter) {
	c.recent.Remove(ctr.elem)
	delete(c.byKey, ctr.key)
}

func (ctr *counter) ended() ended {
	return ended{epoch: ctr.epoch, number: ctr.next, template: ctr.template}
}

// remember sets the template of the counter of key, if it is still in epoch
// and has none.
func (c *counters) remember(key, epoch string, template *logTemplate) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if ctr, ok := c.byKey[key]; ok && ctr.epoch == epoch && ctr.template == nil {
		ctr.template = template
	}
}

// all returns the epochs of every counter, as if they ended now.
func (c *counters) all() []ended {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]ended, 0, len(c.byKey))
	for e := c.recent.Back(); e != nil; e = e.Prev() {
		if ctr, ok := e.Value.(*counter); ok {
			out = append(out, ctr.ended())
		}
	}
	return out
}
