package cluster

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
)

// WatchOwned watches every session key of the bucket and calls fn when a
// session that nodeID owned is no longer its: another node took it over (the
// owner or the epoch changed), or the key was deleted, purged or expired
// (JetStream reports an expiry as a purge with the reason MaxAge, and fn sees
// deleted == true). For a takeover rec is the new record, for a removal rec is
// nil. It does not read the state keys of the split layout (ownershipFilter):
// they change with every flush and never say who owns a session.
//
// With a sharded layout (sessions_shards.go) it watches every shard and the
// old bucket, each on its own watch, and a shard's watches start when the
// layout is adopted if it comes later. A session moved out of the old bucket
// by another node is reported there as a takeover by the mover: rec is the
// forward record, Moved cleared.
//
// The watcher learns which sessions nodeID owns from this Sessions' own
// successful Acquire, Update and Expire calls and from what the watch itself
// reads, records whose Owner is nodeID. After fn reports a session lost, the
// watcher forgets it until nodeID owns it again. A write by this Sessions never
// calls fn, and neither does a delete it made.
//
// WatchOwned returns once the watcher has read the sessions that exist now, so
// a session nodeID already owns is known by then. fn runs one call at a time,
// from the watches' goroutines, and must not block for long. The watch ends
// when ctx ends or stop is called. stop is safe to call more than once and
// from fn; it does not wait for a running fn, though fn is not called for
// events that arrive after stop returns. Opening the bucket and creating the
// watch are sent again while nobody answers them, until ctx ends
// (retryUnanswered); a missing bucket fails at once.
//
// A watch that ends by itself (its subscription closed under it) is logged at
// Error and started again, with backoff while NATS refuses, and its fresh first
// pass brings the owned sessions up to date: a takeover it missed is reported
// then, and an owned session whose key is gone without a marker left to read is
// reported as deleted. If that happens before the first pass finished,
// WatchOwned returns at once and the new watch does the first pass.
func (s *Sessions) WatchOwned(ctx context.Context, nodeID string, fn func(tenant, clientID string, rec *SessionRecord, deleted bool)) (stop func(), err error) {
	if nodeID == "" || fn == nil {
		return nil, fmt.Errorf("cluster: watch sessions: needs a node id and a callback: %w", tether.ErrInvalidInput)
	}

	wctx, cancel := context.WithCancel(ctx)

	r := &ownedReg{nodeID: nodeID, ctx: wctx}
	r.fn = func(tenant, clientID string, rec *SessionRecord, deleted bool) {
		r.mu.Lock()
		defer r.mu.Unlock()

		fn(tenant, clientID, rec, deleted)
	}

	s.smu.Lock()
	s.regs = append(s.regs, r)
	ss := s.shards.Load()
	s.smu.Unlock()

	stop = func() {
		cancel()
		s.unregisterReg(r)
	}

	locs := []int{0}
	if ss != nil {
		for i := range ss.n {
			locs = append(locs, 1+i)
		}
	}

	for _, loc := range locs {
		if err = s.startWatch(ctx, r, loc); err != nil {
			stop()

			return nil, err
		}
	}

	return stop, nil
}

// ownedReg is one WatchOwned: its node, its fn (one call at a time across
// its watches) and the context its watches live on.
type ownedReg struct {
	nodeID string
	fn     func(tenant, clientID string, rec *SessionRecord, deleted bool)
	ctx    context.Context //nolint:containedctx // the lifetime of the watches
	mu     sync.Mutex
}

// startWatch starts r's watch of the bucket at loc and returns once its first
// pass is read, or ctx ends.
func (s *Sessions) startWatch(ctx context.Context, r *ownedReg, loc int) error {
	// Opening the bucket and creating the watch's consumer are sent again
	// while nobody answers them (retryUnanswered), so a node started while
	// the bucket elects a leader starts once it has one.
	var h *sessionHandles

	err := retryUnanswered(ctx, func(actx context.Context) error {
		var herr error

		h, herr = s.handlesAt(actx, loc)

		return herr
	})
	if err != nil {
		return err
	}

	wctx, cancel := context.WithCancel(r.ctx)

	w := &ownedWatch{
		loc:     loc,
		reg:     r,
		nodeID:  r.nodeID,
		fn:      r.fn,
		s:       s,
		owned:   make(map[string]ownedState),
		flights: make(map[string]*watchEvent),
		floors:  make(map[string]uint64),
		kick:    make(chan struct{}, 1),
		ready:   make(chan struct{}),
	}

	// Register before the first read, so a write that lands during the initial
	// pass is seen by the watcher too.
	s.wmu.Lock()
	s.watchers = append(s.watchers, w)
	s.wmu.Unlock()

	fail := func() {
		cancel()
		s.unregister(w)
	}

	// The watch lives on wctx, so the attempt's context is not its own.
	var kw jetstream.KeyWatcher

	err = retryUnanswered(ctx, func(context.Context) error {
		var werr error

		kw, werr = h.kv.Watch(wctx, ownershipFilter)

		return werr
	})
	if err != nil {
		fail()

		return s.wrapErr("watch sessions", err)
	}

	go func() {
		defer cancel()

		w.run(wctx, kw)
	}()

	select {
	case <-w.ready:
		return nil
	case <-ctx.Done():
		fail()

		return s.wrapErr("watch sessions", ctx.Err())
	}
}

// unregister drops one watch.
func (s *Sessions) unregister(w *ownedWatch) {
	s.wmu.Lock()
	defer s.wmu.Unlock()

	s.watchers = slices.DeleteFunc(s.watchers, func(x *ownedWatch) bool { return x == w })
}

// unregisterReg drops r and its watches.
func (s *Sessions) unregisterReg(r *ownedReg) {
	s.smu.Lock()
	s.regs = slices.DeleteFunc(s.regs, func(x *ownedReg) bool { return x == r })
	s.smu.Unlock()

	s.wmu.Lock()
	s.watchers = slices.DeleteFunc(s.watchers, func(x *ownedWatch) bool { return x.reg == r })
	s.wmu.Unlock()
}

// ownedState is what the watcher knows about a session its node owns: the
// revision and epoch of the newest write it has accounted for.
type ownedState struct {
	rev   uint64
	epoch uint64
}

// watchEvent is one change to a key, as the watch delivered it.
type watchEvent struct {
	key     string
	rev     uint64
	deleted bool
	rec     *SessionRecord
}

type fireItem struct {
	key     string
	rec     *SessionRecord
	deleted bool
}

// ownedWatch tracks the sessions one node owns.
//
// Two things make the bookkeeping subtle. The watch delivers changes in
// revision order, but a write of this node can be acknowledged before or after
// the watch delivers it. And the watch can lag behind a write the node already
// knows about. So every decision compares revisions: an event at or below the
// revision the node already accounted for is ignored. For a write in flight
// (between begin and end), the watch's event is parked until the write's
// revision is known, then dropped if it was the write itself.
type ownedWatch struct {
	s      *Sessions
	loc    int       // the bucket it watches (tagRev)
	reg    *ownedReg // the WatchOwned it belongs to
	nodeID string
	fn     func(tenant, clientID string, rec *SessionRecord, deleted bool)

	mu      sync.Mutex
	owned   map[string]ownedState
	flights map[string]*watchEvent // keys with a write in flight, and the newest event parked for each
	floors  map[string]uint64      // keys this node deleted, and the marker's revision
	fires   []fireItem

	kick      chan struct{}
	ready     chan struct{}
	readyOnce sync.Once

	// kw is the running KV watcher, under mu, so a test can end it. resync,
	// under mu, is non-nil during the first pass of a restarted watch and
	// collects the keys it read. beforeRestart, when a test sets it, runs
	// between a watch ending and its replacement starting.
	kw            jetstream.KeyWatcher
	resync        map[string]struct{}
	beforeRestart func()

	// decoded counts the records the watch decoded, so tests can tell the
	// pre-check in consume skipped the rest. consumed counts every entry it
	// read, so tests can tell which writes never reached it.
	decoded  atomic.Uint64
	consumed atomic.Uint64
}

// begin marks a write on key as in flight.
func (w *ownedWatch) begin(key string) {
	w.mu.Lock()
	w.flights[key] = nil
	w.mu.Unlock()
}

// end finishes the write begun on key. ok says it succeeded; rev is then its
// revision. A delete passes deleted == true and rec == nil.
func (w *ownedWatch) end(key string, rev uint64, rec *SessionRecord, deleted, ok bool) {
	w.mu.Lock()

	parked := w.flights[key]
	delete(w.flights, key)

	if ok {
		switch {
		case deleted:
			delete(w.owned, key)

			// The floor makes the watch skip the marker when it arrives. If the
			// watch delivered it already (it is parked, at this revision or
			// later), nothing is left to skip, and a floor would stay forever.
			if parked == nil || parked.rev < rev {
				w.floors[key] = rev
			}
		case rec != nil && rec.Owner == w.nodeID && !rec.Moved:
			w.owned[key] = ownedState{rev: rev, epoch: rec.Epoch}
		default:
			delete(w.owned, key)
		}

		if parked != nil && parked.rev <= rev {
			parked = nil // it was this write, or older
		}
	}

	if parked != nil {
		w.evaluate(*parked)
	}

	pending := len(w.fires) > 0

	w.mu.Unlock()

	if pending {
		w.wake()
	}
}

// handle accounts for one event from the watch.
func (w *ownedWatch) handle(ev watchEvent) {
	w.mu.Lock()

	if parked, inFlight := w.flights[ev.key]; inFlight {
		if parked == nil || ev.rev > parked.rev {
			w.flights[ev.key] = &ev
		}

		w.mu.Unlock()

		return
	}

	w.evaluate(ev)

	pending := len(w.fires) > 0

	w.mu.Unlock()

	if pending {
		w.wake()
	}
}

// evaluate decides what an event means for the node. Callers hold w.mu.
func (w *ownedWatch) evaluate(ev watchEvent) {
	if floor, ok := w.floors[ev.key]; ok {
		if ev.rev <= floor {
			if ev.rev == floor {
				delete(w.floors, ev.key)
			}

			return
		}

		delete(w.floors, ev.key)
	}

	st, tracked := w.owned[ev.key]
	if tracked && ev.rev <= st.rev {
		return
	}

	switch {
	case ev.deleted:
		if tracked {
			delete(w.owned, ev.key)
			w.fires = append(w.fires, fireItem{key: ev.key, deleted: true})
		}
	case ev.rec.Owner == w.nodeID && !ev.rec.Moved && (!tracked || ev.rec.Epoch == st.epoch):
		// This node's own record: a write of its own that the watch delivered
		// before the write returned, or a session it owned before it started
		// watching. A forward record is never owned: the session is in its
		// shard, or about to be.
		w.owned[ev.key] = ownedState{rev: ev.rev, epoch: ev.rec.Epoch}
	case tracked:
		// Another owner, or this node's id at another epoch: the session moved.
		// A forward reads as the record its mover takes the session over with.
		rec := ev.rec
		if rec.Moved {
			r := *rec
			r.Moved = false
			rec = &r
		}

		delete(w.owned, ev.key)
		w.fires = append(w.fires, fireItem{key: ev.key, rec: rec})
	}
}

func (w *ownedWatch) wake() {
	select {
	case w.kick <- struct{}{}:
	default:
	}
}

// run reads the watch until ctx ends and calls fn for what evaluate decided.
// A watch that ends by itself is started again (ruling R26).
func (w *ownedWatch) run(ctx context.Context, kw jetstream.KeyWatcher) {
	defer w.s.unregister(w)

	w.setWatcher(kw)

	for {
		w.read(ctx, kw)
		w.s.stopWatcher(kw)

		if ctx.Err() != nil {
			return
		}

		w.s.c.logger.Error("watch: the sessions watch ended by itself, restarting it", "node", w.nodeID)

		// WatchOwned must not wait on a first pass this watch will never finish.
		w.readyOnce.Do(func() { close(w.ready) })

		if hook := w.beforeRestart; hook != nil {
			hook()
		}

		var ok bool

		if kw, ok = w.restart(ctx); !ok {
			return
		}
	}
}

// read consumes kw until it closes or ctx ends.
func (w *ownedWatch) read(ctx context.Context, kw jetstream.KeyWatcher) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.kick:
		case e, ok := <-kw.Updates():
			if !ok {
				return
			}

			if e == nil { // the sessions that existed at the start have been read
				w.endFirstPass()
				w.readyOnce.Do(func() { close(w.ready) })
			} else {
				w.consume(e)
			}
		}

		w.deliver(ctx)
	}
}

// restart opens a new watch, retrying with backoff until it works or ctx
// ends. Its first pass is a resync (endFirstPass).
func (w *ownedWatch) restart(ctx context.Context) (jetstream.KeyWatcher, bool) {
	delay := consumerRetry

	for {
		h, err := w.s.handlesAt(ctx, w.loc)

		var kw jetstream.KeyWatcher
		if err == nil {
			w.mu.Lock()
			w.resync = make(map[string]struct{})
			w.mu.Unlock()

			kw, err = h.kv.Watch(ctx, ownershipFilter)
		}

		if err == nil {
			w.setWatcher(kw)

			return kw, true
		}

		w.s.c.logger.Error("watch: restarting the sessions watch failed", "node", w.nodeID, "error", err)

		select {
		case <-ctx.Done():
			return nil, false
		case <-time.After(delay):
		}

		delay = min(2*delay, watchRetryMax)
	}
}

// watchRetryMax caps the backoff between attempts to restart a watch.
const watchRetryMax = 5 * time.Second

func (w *ownedWatch) setWatcher(kw jetstream.KeyWatcher) {
	w.mu.Lock()
	w.kw = kw
	w.mu.Unlock()
}

// endFirstPass finishes a restarted watch's first pass: an owned key the pass
// did not read is gone (its marker expired while no watch ran), so it is
// reported deleted. Keys with a write in flight are left to that write.
func (w *ownedWatch) endFirstPass() {
	w.mu.Lock()

	if w.resync != nil {
		for key := range w.owned {
			if _, seen := w.resync[key]; seen {
				continue
			}

			if _, inFlight := w.flights[key]; inFlight {
				continue
			}

			delete(w.owned, key)
			w.fires = append(w.fires, fireItem{key: key, deleted: true})
		}

		w.resync = nil
	}

	w.mu.Unlock()
}

// consume accounts for one entry from the watch. Every node reads every write
// in the cell, and most of them concern sessions it neither owns nor is about
// to own, so a put that evaluate would do nothing with is dropped before its
// record is decoded (skippable). Deletes and purges carry no record.
func (w *ownedWatch) consume(e jetstream.KeyValueEntry) {
	w.consumed.Add(1)

	ev := watchEvent{key: e.Key(), rev: e.Revision(), deleted: e.Operation() != jetstream.KeyValuePut}

	w.mu.Lock()

	if w.resync != nil {
		w.resync[ev.key] = struct{}{}
	}

	skip := !ev.deleted && w.skippable(ev.key, ev.rev, e.Value())

	w.mu.Unlock()

	if skip {
		return
	}

	if !ev.deleted {
		w.decoded.Add(1)

		rec, err := decodeSession(e.Value())
		if err != nil {
			w.s.c.logger.Warn("watch: skipping undecodable session record", "key", ev.key, "error", err)

			return
		}

		ev.rec = rec
	}

	w.handle(ev)
}

// skippable reports whether evaluate, run now, would do nothing with a put of
// data on key at rev, judged without decoding data. When the bytes cannot
// prove it, the answer is false and the record is decoded. Callers hold w.mu.
//
// Deciding here rather than in handle adds nothing to the race consume already
// has with a write's begin and end: a write that begins after this check would
// park the event and then drop it, since the write's revision is newer.
func (w *ownedWatch) skippable(key string, rev uint64, data []byte) bool {
	// A write in flight parks the event for end, and a floor is cleared by the
	// first event past it. Both are rare, so those are decoded.
	if _, inFlight := w.flights[key]; inFlight {
		return false
	}

	if _, floored := w.floors[key]; floored {
		return false
	}

	if st, tracked := w.owned[key]; tracked {
		// At or below the accounted revision is this node's own write,
		// delivered after it returned. Anything newer may be a takeover.
		return rev <= st.rev
	}

	// A key the node does not track matters only when its record names the
	// node: a session it owned before the watch started, or its own write
	// delivered before the write returned.
	return otherOwner(data, w.nodeID)
}

// ownerHead is how every record Sessions writes starts. encoding/json writes a
// struct's fields in declaration order, Owner is SessionRecord's first field
// and has no omitempty, and node IDs only hold letters, digits, '-' and '_', so
// they are never escaped. TestSessionRecordHead pins this.
var ownerHead = []byte(`{"owner":"`)

// otherOwner reports whether data provably decodes to a SessionRecord whose
// Owner is not nodeID, or does not decode at all. It is false whenever it
// cannot tell: a record that does not start with ownerHead (other spacing,
// other field order), one with a backslash anywhere (an escaped owner, or a key
// spelled with escapes), and one with a second key that could be "owner",
// since encoding/json matches keys without regard to case and keeps the last
// of duplicates.
func otherOwner(data []byte, nodeID string) bool {
	rest, ok := bytes.CutPrefix(data, ownerHead)
	if !ok || bytes.IndexByte(rest, '\\') >= 0 {
		return false
	}

	// With no escapes, the owner ends at the next quote and is what decodes.
	end := bytes.IndexByte(rest, '"')
	if end < 0 || string(rest[:end]) == nodeID {
		return false
	}

	return !hasOwnerKey(rest[end+1:])
}

// hasOwnerKey reports whether b holds the quoted string "owner" in any mix of
// case. With no escapes in b that is the only way to spell a key encoding/json
// would match to Owner: no rune outside ASCII folds to one of its letters
// (TestOwnerLettersFoldOnlyInASCII). It looks for the 'w' first, which a
// typical record holds only a few of.
func hasOwnerKey(b []byte) bool {
	return ownerKeyAround(b, 'w') || ownerKeyAround(b, 'W')
}

func ownerKeyAround(b []byte, c byte) bool {
	for from := 0; ; {
		i := bytes.IndexByte(b[from:], c)
		if i < 0 {
			return false
		}

		i += from

		if i >= 2 && i+4 < len(b) && b[i-2] == '"' && b[i-1]|0x20 == 'o' &&
			b[i+1]|0x20 == 'n' && b[i+2]|0x20 == 'e' && b[i+3]|0x20 == 'r' && b[i+4] == '"' {
			return true
		}

		from = i + 1
	}
}

// deliver calls fn for every decision waiting, on this goroutine.
func (w *ownedWatch) deliver(ctx context.Context) {
	w.mu.Lock()
	fires := w.fires
	w.fires = nil
	w.mu.Unlock()

	for _, f := range fires {
		if ctx.Err() != nil {
			return
		}

		tenant, clientID, err := splitSessionKey(f.key)
		if err != nil {
			w.s.c.logger.Warn("watch: skipping undecodable session key", "key", f.key, "error", err)

			continue
		}

		w.fn(tenant, clientID, f.rec, f.deleted)
	}
}
