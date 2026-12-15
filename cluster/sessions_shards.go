package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
)

// The sharded sessions bucket (Config.SessionShards).
//
// A cell whose layout says n shards keeps each session in the bucket
// Config.ShardBucket(n, i), with i FNV-1a of the session key mod n. A state
// key hashes as its session key does, so the split layout's fence, which
// needs both keys in one stream, still holds.
//
// The layout lives on layoutKey in the old bucket (Config.SessionsBucket),
// which every release opens, and is written once: a node configured with
// more than one shard creates it when every live node lists capSessionShards
// (propose). Every node reads it at start and watches it (StartShards). A
// node that has seen it starts watching the shards and then reports the shard
// count in its heartbeats (Members.seeShards), a promise never to create a
// session in the old bucket again.
//
// A new session goes into its shard only once every live node has made that
// promise (Members.allSeeShards). Until then a node that has seen the layout
// waits before creating one: two nodes creating the same session, one in the
// old bucket and one in a shard, would each win its own compare-and-set.
//
// A session already in the old bucket moves when it is next acquired (move):
// a compare-and-set turns its record into a forward record (Moved), which
// fences the old owner like any takeover, and the session is then created in
// its shard and the forward deleted. A reader that finds a forward and no
// record in the shard finishes the move (find). A forward next to a shard
// record, or next to a shard's delete marker, says nothing.
//
// The revision Sessions hands out names its bucket in its top 16 bits: 0 for
// the old bucket, 1 + i for shard i (tagRev). A write goes back to the bucket
// its revision came from without reading anything. That leaves 2^48 writes
// per shard, about 89 years at 100k a second.
//
// The old bucket retires once nothing but the layout key is left in it
// (checkRetired): every session there moved, expired or was deleted. From
// then on a lookup that misses in the shard stops there.

// MaxSessionShards is the most shards Config.SessionShards allows.
const MaxSessionShards = 64

const (
	// layoutKey holds the cell's layoutRecord in the old bucket. One token,
	// so no session filter (ownershipFilter, a tenant's "<tenant>.*")
	// matches it.
	layoutKey = "layout"

	// revBits is how many low bits of a revision Sessions hands out hold
	// the stream sequence; the bits above name the bucket.
	revBits = 48
	revMask = 1<<revBits - 1

	// forwardTTL is how long a forward record lives. A move that stopped
	// halfway is finished by the next reader long before (a connect, or the
	// dead node's reclaim), and a forward its mover could not delete goes
	// with it.
	forwardTTL = 10 * time.Minute

	// forwardDropTries is how often a mover tries to delete its forward.
	forwardDropTries = 2

	// allSeePoll is how often a new session waiting for every node to see
	// the layout looks again.
	allSeePoll = 50 * time.Millisecond

	// retiredEvery is how many layout ticks pass between checks of whether
	// the old bucket has emptied.
	retiredEvery = 15
)

// layoutRecord is the value of layoutKey.
type layoutRecord struct {
	Shards  int  `json:"shards"`
	Retired bool `json:"retired,omitempty"`
}

// shardSet is the layout as this node has seen it. ready is set once this
// node watches the shards for every WatchOwned (adopt).
type shardSet struct {
	n       int
	h       []atomic.Pointer[sessionHandles]
	retired atomic.Bool
	ready   atomic.Bool
}

func newShardSet(lr layoutRecord) *shardSet {
	ss := &shardSet{n: lr.Shards, h: make([]atomic.Pointer[sessionHandles], lr.Shards)}
	ss.retired.Store(lr.Retired)

	return ss
}

// shardOf is the shard of key among n.
func shardOf(key string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))

	return int(h.Sum32() % uint32(n)) //nolint:gosec // n is at most MaxSessionShards
}

// tagRev is the revision Sessions hands out for sequence seq of the bucket at
// loc (0 the old bucket, 1 + i shard i).
func tagRev(loc int, seq uint64) uint64 {
	return uint64(loc)<<revBits | seq //nolint:gosec // loc is at most MaxSessionShards
}

// untagRev is the inverse of tagRev.
func untagRev(rev uint64) (loc int, seq uint64) {
	return int(rev >> revBits), rev & revMask
}

// handlesAt returns the handles of the bucket at loc. A shard needs the layout.
func (s *Sessions) handlesAt(ctx context.Context, loc int) (*sessionHandles, error) {
	if loc == 0 {
		return s.handles(ctx)
	}

	ss := s.shards.Load()
	if ss == nil || loc > ss.n {
		return nil, fmt.Errorf("cluster: session revision names bucket %d, which this node does not know: %w", loc, tether.ErrInvalidInput)
	}

	slot := &ss.h[loc-1]
	if h := slot.Load(); h != nil {
		return h, nil
	}

	h, err := s.open(ctx, s.cfg.ShardBucket(ss.n, loc-1), loc)
	if err != nil {
		return nil, err
	}

	slot.CompareAndSwap(nil, h)

	return slot.Load(), nil
}

// shardHandles returns the handles of key's shard.
func (s *Sessions) shardHandles(ctx context.Context, ss *shardSet, key string) (*sessionHandles, error) {
	return s.handlesAt(ctx, 1+shardOf(key, ss.n))
}

// allSee reports whether a session may be created in a shard of the layout
// ss: this node watches the shards, and every live node has seen the layout.
// Without a gate the second holds.
func (s *Sessions) allSee(ss *shardSet) bool {
	if !ss.ready.Load() {
		return false
	}

	m := s.gate.Load()

	return m == nil || m.allSeeShards(ss.n)
}

// Shards reports the cell's session layout as this node has seen it: n is
// its shard count, 0 while the cell has none (or this node has not read it),
// and settled says new sessions go into the shards and sessions in the old
// bucket move when acquired, because every live node has seen the layout.
// While n is above 0 and settled is false, new sessions wait.
func (s *Sessions) Shards() (n int, settled bool) {
	ss := s.shards.Load()
	if ss == nil {
		return 0, false
	}

	return ss.n, s.allSee(ss)
}

// waitAllSee waits until allSee(ss) or ctx ends.
func (s *Sessions) waitAllSee(ctx context.Context, ss *shardSet) error {
	t := time.NewTicker(allSeePoll)
	defer t.Stop()

	for !s.allSee(ss) {
		select {
		case <-ctx.Done():
			return fmt.Errorf("cluster: acquire session: waiting for every node to see the sharded sessions layout: %w: %w",
				ErrUnavailable, ctx.Err())
		case <-t.C:
		}
	}

	return nil
}

// StartShards reads the cell's session layout, follows it from then on, and
// on a node configured with more than one shard (Config.SessionShards)
// writes it once every live node can read shards. The broker calls it once,
// before WatchOwned. It returns once the layout as it is now has been read
// and, when there is one, the shards are watched (WatchOwned) and opened.
// The work ends when ctx ends or stop is called.
//
// A Sessions that never calls it uses the old bucket alone until it reads a
// forward record, and then reads the layout.
func (s *Sessions) StartShards(ctx context.Context) (stop func(), err error) {
	h, err := s.handles(ctx)
	if err != nil {
		return nil, err
	}

	lctx, cancel := context.WithCancel(ctx)

	var kw jetstream.KeyWatcher

	err = retryUnanswered(ctx, func(context.Context) error {
		var werr error

		kw, werr = h.kv.Watch(lctx, layoutKey)

		return werr
	})
	if err != nil {
		cancel()

		return nil, s.wrapErr("watch session layout", err)
	}

	// The first pass: the layout as it is, then nil.
	for first := true; first; {
		select {
		case <-ctx.Done():
			cancel()

			return nil, s.wrapErr("read session layout", ctx.Err())
		case e, ok := <-kw.Updates():
			switch {
			case !ok:
				first = false
			case e == nil:
				first = false
			default:
				s.adoptEntry(lctx, e)
			}
		}
	}

	go s.followLayout(lctx, h, kw)

	return cancel, nil
}

// followLayout adopts the layout as it changes, proposes it while there is
// none, and checks whether the old bucket has retired.
func (s *Sessions) followLayout(ctx context.Context, h *sessionHandles, kw jetstream.KeyWatcher) {
	tick := s.cfg.Heartbeat
	if tick <= 0 {
		tick = DefaultHeartbeat
	}

	t := time.NewTicker(tick)
	defer t.Stop()

	s.propose(ctx, h)

	ticks := 0

	for {
		var updates <-chan jetstream.KeyValueEntry
		if kw != nil {
			updates = kw.Updates()
		}

		select {
		case <-ctx.Done():
			if kw != nil {
				s.stopWatcher(kw)
			}

			return
		case e, ok := <-updates:
			switch {
			case !ok:
				s.c.logger.Error("watch: the session layout watch ended by itself, restarting it")

				kw = nil
			case e != nil:
				s.adoptEntry(ctx, e)
			}
		case <-t.C:
			if kw == nil {
				if w, err := h.kv.Watch(ctx, layoutKey); err == nil {
					kw = w
				}
			}

			s.propose(ctx, h)

			ticks++
			if ticks%retiredEvery == 0 {
				s.checkRetired(ctx, h)
			}
		}
	}
}

func (s *Sessions) adoptEntry(ctx context.Context, e jetstream.KeyValueEntry) {
	if e.Operation() != jetstream.KeyValuePut {
		s.c.logger.Error("the session layout was deleted; this node keeps the layout it saw")

		return
	}

	var lr layoutRecord
	if err := json.Unmarshal(e.Value(), &lr); err != nil {
		s.c.logger.Error("ignoring an unreadable session layout", "error", err)

		return
	}

	s.adopt(ctx, lr)
}

// adopt makes lr this node's layout: it opens the shards, starts watching
// them for every WatchOwned, and then reports the layout in the node's
// heartbeats. A layout with another shard count than the one adopted is
// logged and ignored; changing it is not supported.
func (s *Sessions) adopt(ctx context.Context, lr layoutRecord) {
	if lr.Shards < 2 || lr.Shards > MaxSessionShards {
		s.c.logger.Error("ignoring a session layout with an impossible shard count", "shards", lr.Shards)

		return
	}

	s.smu.Lock()

	if ss := s.shards.Load(); ss != nil {
		s.smu.Unlock()

		switch {
		case ss.n != lr.Shards:
			s.c.logger.Error("the session layout changed its shard count, which is not supported; keeping the one seen first",
				"shards", ss.n, "layout", lr.Shards)
		case lr.Retired && !ss.retired.Load():
			ss.retired.Store(true)
			s.c.logger.Info("the old sessions bucket is empty; lookups stop at the shards", "shards", ss.n)
		}

		return
	}

	ss := newShardSet(lr)
	s.shards.Store(ss)
	regs := slices.Clone(s.regs)

	s.smu.Unlock()

	if s.cfg.SessionShards > 0 && s.cfg.SessionShards != lr.Shards {
		s.c.logger.Error("this node's session_shards differs from the cell's layout; following the cell",
			"configured", s.cfg.SessionShards, "shards", lr.Shards)
	}

	s.c.logger.Info("sessions are sharded", "shards", lr.Shards, "retired", lr.Retired)

	for _, r := range regs {
		for i := range ss.n {
			if !s.startWatchRetrying(ctx, r, 1+i) {
				return
			}
		}
	}

	// A WatchOwned that registers from now on watches the shards itself.
	ss.ready.Store(true)

	if m := s.gate.Load(); m != nil {
		m.seeShards(ss.n)
	}
}

// startWatchRetrying starts r's watch of the bucket at loc, trying again
// with backoff until it starts, r stops or ctx ends. It reports whether it
// started (or r stopped, which needs none).
func (s *Sessions) startWatchRetrying(ctx context.Context, r *ownedReg, loc int) bool {
	delay := consumerRetry

	for {
		err := s.startWatch(ctx, r, loc)
		if err == nil || r.ctx.Err() != nil {
			return true
		}

		if ctx.Err() != nil {
			return false
		}

		s.c.logger.Error("watch: starting a shard's sessions watch failed", "node", r.nodeID, "bucket", loc, "error", err)

		select {
		case <-ctx.Done():
			return false
		case <-time.After(delay):
		}

		delay = min(2*delay, watchRetryMax)
	}
}

// propose writes the layout of Config.SessionShards shards when there is
// none yet and every live node can read shards.
func (s *Sessions) propose(ctx context.Context, h *sessionHandles) {
	if s.cfg.SessionShards < 2 || s.shards.Load() != nil {
		return
	}

	if m := s.gate.Load(); m != nil && !m.allHave(capSessionShards) {
		return
	}

	data, err := json.Marshal(layoutRecord{Shards: s.cfg.SessionShards})
	if err != nil {
		return
	}

	_, err = h.kv.Create(ctx, layoutKey, data)

	switch {
	case err == nil:
		s.c.logger.Info("wrote the cell's sharded sessions layout", "shards", s.cfg.SessionShards)
		s.adopt(ctx, layoutRecord{Shards: s.cfg.SessionShards})
	case errors.Is(err, jetstream.ErrKeyExists):
		// Another node wrote it; the watch brings it.
	default:
		s.c.logger.Warn("could not write the cell's sharded sessions layout; trying again", "error", err)
	}
}

// checkRetired marks the layout retired once the old bucket holds nothing
// but the layout key. Once every node has seen the layout none creates a
// session there, so it stays empty.
func (s *Sessions) checkRetired(ctx context.Context, h *sessionHandles) {
	ss := s.shards.Load()
	if ss == nil || ss.retired.Load() || !s.allSee(ss) {
		return
	}

	st, err := h.kv.Status(ctx)
	if err != nil || st.Values() != 1 {
		return
	}

	e, err := h.kv.Get(ctx, layoutKey)
	if err != nil {
		return
	}

	var lr layoutRecord
	if err = json.Unmarshal(e.Value(), &lr); err != nil || lr.Shards != ss.n || lr.Retired {
		return
	}

	lr.Retired = true

	data, err := json.Marshal(lr)
	if err != nil {
		return
	}

	if _, err = h.kv.Update(ctx, layoutKey, data, e.Revision()); err == nil {
		s.adopt(ctx, lr)
	}
}

// loadLayout reads the layout once, for a Sessions that did not call
// StartShards and has just read a forward record.
func (s *Sessions) loadLayout(ctx context.Context, h *sessionHandles) error {
	e, err := h.kv.Get(ctx, layoutKey)
	if err != nil {
		return s.wrapErr("read session layout", err)
	}

	s.adoptEntry(ctx, e)

	if s.shards.Load() == nil {
		return fmt.Errorf("cluster: read session layout: none usable: %w", ErrUnavailable)
	}

	return nil
}

// find reads key where its session lives: in its shard, or in the old bucket
// while that has not retired. It returns the handles of the bucket it found
// the session in, or, when there is none, of the bucket a new one goes into
// (its shard once there is a layout), with what that bucket holds.
//
// A forward record in the old bucket with nothing in the shard is a move
// that stopped halfway: find finishes it (finish) and returns the shard.
// Finishing writes, so a caller that does not hold key's lock passes locked
// false and find takes it for that.
func (s *Sessions) find(ctx context.Context, key string, locked bool) (*sessionHandles, sessionRead, stateRead, error) {
	hL, err := s.handles(ctx)
	if err != nil {
		return nil, sessionRead{}, stateRead{}, err
	}

	ss := s.shards.Load()
	if ss == nil {
		cur, st, rerr := s.readSession(ctx, hL, key)
		if rerr != nil || cur.state != stateLive || !cur.rec.Moved {
			return hL, cur, st, rerr
		}

		// Moved by a node that knows a layout this one has not read.
		if lerr := s.loadLayout(ctx, hL); lerr != nil {
			return nil, sessionRead{}, stateRead{}, lerr
		}

		ss = s.shards.Load()
	}

	hT, err := s.shardHandles(ctx, ss, key)
	if err != nil {
		return nil, sessionRead{}, stateRead{}, err
	}

	cur, st, err := s.readSession(ctx, hT, key)
	if err != nil || cur.state == stateLive || ss.retired.Load() {
		return hT, cur, st, err
	}

	old, oldSt, err := s.readSession(ctx, hL, key)

	switch {
	case err != nil:
		return nil, sessionRead{}, stateRead{}, err
	case old.state != stateLive:
		return hT, cur, st, nil
	case !old.rec.Moved:
		return hL, old, oldSt, nil
	case cur.state == stateMarker:
		// The shard's record was deleted after a move whose forward is
		// still there: the session is gone.
		return hT, cur, st, nil
	}

	if !locked {
		// Read again under the lock, which finishing needs.
		unlock, lerr := s.keys.lock(ctx, key)
		if lerr != nil {
			return nil, sessionRead{}, stateRead{}, s.wrapErr("read session", lerr)
		}
		defer unlock()

		return s.find(ctx, key, true)
	}

	if err = s.finish(ctx, hL, hT, key, old, cur.rev); err != nil && !isLostCAS(err) {
		return nil, sessionRead{}, stateRead{}, s.wrapErr("finish a session's move to its shard", err)
	}

	cur, st, err = s.readSession(ctx, hT, key)

	return hT, cur, st, err
}

// forwardOf is the forward record a move by nodeID writes over cur: cur's
// record, still pointing at its state key when it is split, with the new
// owner and epoch, marked Moved.
func forwardOf(cur *SessionRecord, nodeID string) *SessionRecord {
	f := *cur
	if f.StateRev > 0 {
		f = *ownershipOf(cur, cur.StateRev)
	}

	f.Owner = nodeID
	f.Epoch = cur.Epoch + 1
	f.Moved = true

	return &f
}

// move takes over the session cur read in the old bucket by moving it to
// its shard: the forward record first, as a compare-and-set from cur (it
// fences the old owner), then the state read again (final now, since every
// state write is fenced on the old key), then the record build makes from it
// created in the shard, then the forward and the old state key deleted.
//
// A create that loses because a reader finished the move from the forward
// first finds the forward's record in the shard, at the new owner and epoch,
// and writes build's record over it. Anything else there means another node
// took the session since, and move loses.
func (s *Sessions) move(ctx context.Context, hL *sessionHandles, key, nodeID string, cur sessionRead, first stateRead,
	build func(*SessionRecord) *SessionRecord,
) (rec, prev *SessionRecord, rev uint64, err error) {
	ss := s.shards.Load()

	hT, err := s.shardHandles(ctx, ss, key)
	if err != nil {
		return nil, nil, 0, err
	}

	dest, err := s.read(ctx, hT, key)
	if err != nil {
		return nil, nil, 0, err
	}

	if dest.state == stateLive {
		return nil, nil, 0, fmt.Errorf("cluster: acquire session: %w: its shard holds it now", ErrLostCAS)
	}

	frev, err := s.write(ctx, hL, key, forwardOf(cur.rec, nodeID), cur.rev, forwardTTL)
	if err != nil {
		return nil, nil, 0, err
	}

	prev = cur.rec

	if cur.rec.StateRev > 0 {
		st, rerr := s.readState(ctx, hL, key)

		switch {
		case rerr != nil:
			s.c.logger.Warn("could not read a moving session's state again; it may miss the last write of its previous owner",
				"key", key, "error", rerr)
		case st.rev != first.rev:
			prev = merge(ownershipOf(cur.rec, cur.rec.StateRev), st.st)
		}
	}

	next := built(build, prev, nodeID)
	next.StateRev = 0
	next.Moved = false

	rev, err = s.write(ctx, hT, key, next, dest.rev, 0)
	if err != nil && isLostCAS(err) {
		var again sessionRead

		if again, err = s.read(ctx, hT, key); err == nil {
			if again.state != stateLive || again.rec.Owner != nodeID || again.rec.Epoch != next.Epoch {
				return nil, nil, 0, fmt.Errorf("cluster: acquire session: %w: taken from its shard while it moved", ErrLostCAS)
			}

			rev, err = s.write(ctx, hT, key, next, again.rev, 0)
		}
	}

	if err != nil {
		// The forward stays: whoever reads the session next finishes the move.
		return nil, nil, 0, err
	}

	s.dropForward(ctx, hL, key, frev)

	return next, prev, rev, nil
}

// finish completes a move that stopped halfway: fwd is the forward record
// read from the old bucket with its final state, and the shard held nothing
// at revision dest. The shard gets the forward's record, as a create, so of
// two readers finishing the same move one wins; then the forward goes.
func (s *Sessions) finish(ctx context.Context, hL, hT *sessionHandles, key string, fwd sessionRead, dest uint64) error {
	rec := *fwd.rec
	rec.Moved = false
	rec.StateRev = 0

	if _, err := s.write(ctx, hT, key, &rec, dest, 0); err != nil {
		return err
	}

	s.c.logger.Info("finished moving a session to its shard", "key", key, "owner", rec.Owner)
	s.dropForward(ctx, hL, key, fwd.rev)

	return nil
}

// dropForward deletes the forward record at revision rev and the old state
// key, forwardDropTries times at most. One it cannot delete expires after
// forwardTTL.
func (s *Sessions) dropForward(ctx context.Context, hL *sessionHandles, key string, rev uint64) {
	var err error

	for range forwardDropTries {
		if err = s.remove(ctx, hL, key, rev); err == nil || isLostCAS(err) {
			return
		}
	}

	s.c.logger.Warn("could not delete a moved session's forward record; it expires on its own",
		"key", key, "ttl", forwardTTL, "error", err)
}
