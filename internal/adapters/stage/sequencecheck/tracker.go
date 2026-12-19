// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.
// SPDX-License-Identifier: MPL-2.0

package sequencecheck

import (
	"container/list"
	"slices"
	"sync"
	"time"
	"uuid"
)

// Outcomes of a number, the values of the outcome label.
const (
	// The number arrived complete and in order.
	outcomeOK = "ok"
	// The number arrived complete after a later number.
	outcomeReordered = "reordered"
	// The number, or records of it, arrived again.
	outcomeDuplicate = "duplicate"
	// The number did not arrive within the gap timeout.
	outcomeLost = "lost"
	// The number arrived after it was counted lost.
	outcomeLate = "late"
	// Records of the number were still missing after the gap timeout.
	outcomeIncomplete = "incomplete"
	// A burn marker settled the number: the event failed after it was
	// numbered, so it was never accepted.
	outcomeBurned = "burned"
	// The number is lower than the first the check saw of its epoch, e.g.
	// after the check started amid a sequence; it is not checked.
	outcomeBeforeStart = "before_start"
)

// outcomes lists the outcomes in a fixed order, for the metrics.
func outcomes() []string {
	return []string{
		outcomeOK, outcomeReordered, outcomeDuplicate, outcomeLost,
		outcomeLate, outcomeIncomplete, outcomeBurned, outcomeBeforeStart,
	}
}

const (
	// maxMarkedGap bounds the numbers one jump marks missing; the numbers
	// before them count as lost at once instead of being waited for.
	maxMarkedGap = 100_000
	// maxLostKept bounds the lost numbers an epoch remembers to recognise
	// late arrivals; beyond it they are forgotten and a late arrival counts
	// as a duplicate.
	maxLostKept = 10_000
	// clockMargin is how much later than the check's start an epoch has to
	// begin, by its UUIDv7, to count as seen from its first number: clocks of
	// instances differ.
	clockMargin = time.Minute
)

// arrival is one numbered event of an epoch as the check saw it: the records
// of the number it held and how many the number has in all.
type arrival struct {
	epoch   string
	key     string
	number  int64
	records int
	count   int
	// burned marks the burn marker of the number.
	burned bool
}

// closing is a close marker of an epoch: every number up to last was
// assigned.
type closing struct {
	epoch string
	key   string
	last  int64
}

// gap is a range of numbers of an epoch with the same outcome, to be logged.
type gap struct {
	outcome  string
	epoch    string
	key      string
	from, to int64
}

// part is a number of which records are still missing.
type part struct {
	expected, seen int
	outcome        string
	since          time.Time
}

type epochState struct {
	id, key string
	// first is the first number the check saw of the epoch; next is the
	// number after the highest seen.
	first, next int64
	missing     map[int64]time.Time
	partial     map[int64]*part
	lost        map[int64]struct{}
	used        time.Time
	elem        *list.Element
}

func (e *epochState) pending() bool {
	return len(e.missing) > 0 || len(e.partial) > 0
}

// tracker follows the numbers of every epoch.
type tracker struct {
	mu         sync.Mutex
	epochs     map[string]*epochState
	recent     *list.List // front: used last
	waiting    map[*epochState]struct{}
	gapTimeout time.Duration
	idleTTL    time.Duration
	// start is when the check started; an epoch that began after it was
	// seen from its first number.
	start time.Time
}

func newTracker(gapTimeout, idleTTL time.Duration, start time.Time) *tracker {
	return &tracker{
		epochs:     map[string]*epochState{},
		recent:     list.New(),
		waiting:    map[*epochState]struct{}{},
		gapTimeout: gapTimeout,
		idleTTL:    idleTTL,
		start:      start,
	}
}

// observe takes the arrivals of one event and returns the outcomes it
// settled, with the numbers counted lost at once.
func (t *tracker) observe(now time.Time, arrivals []arrival) (map[string]int, []gap) {
	t.mu.Lock()
	defer t.mu.Unlock()

	counts := map[string]int{}
	var gaps []gap
	for _, a := range arrivals {
		e := t.epoch(a, now)
		switch {
		case a.number >= e.next:
			if a.number > e.next {
				if g, ok := e.markMissing(a.number, now); ok {
					counts[outcomeLost] += int(g.to - g.from + 1)
					gaps = append(gaps, g)
				}
				t.waiting[e] = struct{}{}
			}
			e.next = a.number + 1
			if a.burned {
				counts[outcomeBurned]++
			} else {
				t.land(e, a, outcomeOK, now, counts)
			}
		case a.number < e.first:
			counts[outcomeBeforeStart]++
		case a.burned:
			burnedAgain(e, a, counts)
		default:
			t.again(e, a, now, counts)
		}
	}
	return counts, gaps
}

// epoch returns the state of a's epoch. A new one starts at 1 if the check
// saw it begin, else at a's number.
func (t *tracker) epoch(a arrival, now time.Time) *epochState {
	e, ok := t.epochs[a.epoch]
	if !ok {
		first := a.number
		if t.seenFromStart(a.epoch, now) {
			first = 1
		}
		e = t.newEpoch(a.epoch, first)
	} else {
		t.recent.MoveToFront(e.elem)
	}
	if e.key == "" {
		e.key = a.key
	}
	e.used = now
	return e
}

func (t *tracker) newEpoch(id string, first int64) *epochState {
	e := &epochState{
		id: id, first: first, next: first,
		missing: map[int64]time.Time{}, partial: map[int64]*part{}, lost: map[int64]struct{}{},
	}
	e.elem = t.recent.PushFront(e)
	t.epochs[id] = e
	return e
}

// seenFromStart reports whether the check, not knowing epoch, saw none of
// its numbers yet: epoch is a UUIDv7 created later than the check started
// and, with an idle TTL, too recently to be an epoch the check forgot. An
// epoch is forgotten an idle TTL after its last number, which comes after its
// creation; the clock margin covers a creating clock that runs ahead.
func (t *tracker) seenFromStart(epoch string, now time.Time) bool {
	u, err := uuid.Parse(epoch)
	const version, bits = 7, 8
	if err != nil || u[6]>>4 != version {
		return false
	}
	var ms int64
	for _, b := range u[:6] {
		ms = ms<<bits | int64(b)
	}
	created := time.UnixMilli(ms)
	if t.idleTTL > 0 && !created.After(now.Add(-t.idleTTL).Add(clockMargin)) {
		return false
	}
	return created.After(t.start.Add(clockMargin))
}

// close takes the close markers of one event: every number of an epoch up to
// its last that has not arrived is missing. It returns the numbers counted
// lost at once and how many markers ended an epoch the check tracks; the
// marker of an epoch the check did not see begin, and of which it saw no
// number, is not checked.
func (t *tracker) close(now time.Time, closings []closing) (map[string]int, []gap, int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	counts := map[string]int{}
	var gaps []gap
	checked := 0
	for _, c := range closings {
		e, ok := t.epochs[c.epoch]
		switch {
		case ok:
			t.recent.MoveToFront(e.elem)
		case t.seenFromStart(c.epoch, now):
			e = t.newEpoch(c.epoch, 1)
		default:
			continue
		}
		checked++
		if e.key == "" {
			e.key = c.key
		}
		e.used = now
		if c.last < e.next {
			continue
		}
		if g, lost := e.markMissing(c.last+1, now); lost {
			counts[outcomeLost] += int(g.to - g.from + 1)
			gaps = append(gaps, g)
		}
		e.next = c.last + 1
		t.waiting[e] = struct{}{}
	}
	return counts, gaps, checked
}

// markMissing marks the numbers between the highest seen and n missing. Of a
// jump larger than maxMarkedGap, it returns the numbers beyond the bound,
// counted lost at once.
func (e *epochState) markMissing(n int64, now time.Time) (gap, bool) {
	from := e.next
	var lost gap
	ok := false
	if n-from > maxMarkedGap {
		lost = gap{outcome: outcomeLost, epoch: e.id, key: e.key, from: from, to: n - maxMarkedGap - 1}
		from, ok = n-maxMarkedGap, true
	}
	for m := from; m < n; m++ {
		e.missing[m] = now
	}
	return lost, ok
}

// again handles a number at or below the highest seen.
func (t *tracker) again(e *epochState, a arrival, now time.Time, counts map[string]int) {
	if _, ok := e.missing[a.number]; ok {
		delete(e.missing, a.number)
		t.land(e, a, outcomeReordered, now, counts)
		return
	}
	if p, ok := e.partial[a.number]; ok {
		p.seen += a.records
		switch {
		case p.seen == p.expected:
			delete(e.partial, a.number)
			counts[p.outcome]++
		case p.seen > p.expected:
			delete(e.partial, a.number)
			counts[p.outcome]++
			counts[outcomeDuplicate]++
		}
		return
	}
	if _, ok := e.lost[a.number]; ok {
		delete(e.lost, a.number)
		counts[outcomeLate]++
		return
	}
	counts[outcomeDuplicate]++
}

// burnedAgain handles the burn marker of a number at or below the highest
// seen. It settles a number waited for as burned, and one counted lost as
// late, as for a late event. A marker for a number that arrived means the
// event was delivered after all, e.g. to one of two sinks: a duplicate.
func burnedAgain(e *epochState, a arrival, counts map[string]int) {
	if _, ok := e.missing[a.number]; ok {
		delete(e.missing, a.number)
		counts[outcomeBurned]++
		return
	}
	if _, ok := e.partial[a.number]; ok {
		delete(e.partial, a.number)
		counts[outcomeBurned]++
		return
	}
	if _, ok := e.lost[a.number]; ok {
		delete(e.lost, a.number)
		counts[outcomeLate]++
		return
	}
	counts[outcomeDuplicate]++
}

// land records the first arrival of a number, complete or in part.
func (t *tracker) land(e *epochState, a arrival, outcome string, now time.Time, counts map[string]int) {
	switch {
	case a.count <= 0 || a.records == a.count:
		counts[outcome]++
	case a.records > a.count:
		counts[outcome]++
		counts[outcomeDuplicate]++
	default:
		e.partial[a.number] = &part{expected: a.count, seen: a.records, outcome: outcome, since: now}
		t.waiting[e] = struct{}{}
	}
}

// sweep counts the numbers missing, and the parts incomplete, for longer
// than the gap timeout, and forgets the epochs idle for longer than the idle
// TTL; what a forgotten epoch still waited for counts as lost or incomplete.
func (t *tracker) sweep(now time.Time) (map[string]int, []gap) {
	t.mu.Lock()
	defer t.mu.Unlock()

	counts := map[string]int{}
	var gaps []gap
	for e := range t.waiting {
		gaps = append(gaps, t.expire(e, now, false, counts)...)
	}
	if t.idleTTL > 0 {
		for el := t.recent.Back(); el != nil; el = t.recent.Back() {
			e, ok := el.Value.(*epochState)
			if !ok || now.Sub(e.used) <= t.idleTTL {
				break
			}
			gaps = append(gaps, t.expire(e, now, true, counts)...)
			t.recent.Remove(el)
			delete(t.epochs, e.id)
		}
	}
	return counts, gaps
}

// expire settles the numbers of e waited for longer than the gap timeout,
// or all of them with force.
func (t *tracker) expire(e *epochState, now time.Time, force bool, counts map[string]int) []gap {
	due := func(since time.Time) bool { return force || now.Sub(since) >= t.gapTimeout }
	var lost, incomplete []int64
	for n, since := range e.missing {
		if due(since) {
			delete(e.missing, n)
			lost = append(lost, n)
		}
	}
	for n, p := range e.partial {
		if due(p.since) {
			delete(e.partial, n)
			incomplete = append(incomplete, n)
		}
	}
	if !e.pending() {
		delete(t.waiting, e)
	}
	counts[outcomeLost] += len(lost)
	counts[outcomeIncomplete] += len(incomplete)
	if len(e.lost)+len(lost) > maxLostKept {
		clear(e.lost)
	}
	for _, n := range lost {
		e.lost[n] = struct{}{}
	}
	return append(ranges(e, outcomeLost, lost), ranges(e, outcomeIncomplete, incomplete)...)
}

// ranges joins consecutive numbers into gaps.
func ranges(e *epochState, outcome string, numbers []int64) []gap {
	slices.Sort(numbers)
	var out []gap
	for _, n := range numbers {
		if last := len(out) - 1; last >= 0 && out[last].to == n-1 {
			out[last].to = n
			continue
		}
		out = append(out, gap{outcome: outcome, epoch: e.id, key: e.key, from: n, to: n})
	}
	return out
}

// stats returns the epochs tracked and the numbers waited for.
func (t *tracker) stats() (int, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	waiting := 0
	for e := range t.waiting {
		waiting += len(e.missing) + len(e.partial)
	}
	return len(t.epochs), waiting
}
