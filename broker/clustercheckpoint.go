package broker

import (
	"context"
	"errors"
	"hash/fnv"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cluster"
)

// Cursor checkpoints (cluster.Config.CursorCheckpoints, cluster/checkpoints.go).
//
// A tracked session that keeps up with its tenant's log follows: the flusher
// adds it to the node's followers, writes its record once naming the node's
// checkpoint (session.follow), and from then on does not write it for a cursor
// that only moved. Every flush round computes, for each tenant, the lowest
// cursor among its followers and writes it as the node's checkpoint. A
// follower is still written for anything else that changes, and every
// followRefresh for its cursor alone.
//
// A follower that falls behind for followLag, leaves the live position
// (replaying, pinned), or whose epoch moved under it on this node (a
// handover) stops following: its next record names no checkpoint, and it
// leaves the followers once that write is acknowledged. A session that ended
// or was lost stays among them, its cursor where it stopped, until a leader
// read shows its record no longer names this checkpoint at its epoch
// (verifyFollower): until then a CONNECT elsewhere could still resolve it.

const (
	// defaultFollowRefresh is how often a follower's record is written for
	// its cursor alone, give or take a tenth: what a node that cannot read
	// the checkpoint replays at most.
	defaultFollowRefresh = 10 * time.Minute
	// defaultFollowLag is how long a follower may stay behind the live
	// position a flush round before saw before it stops following.
	defaultFollowLag = 5 * time.Second
	// followVerifySlots bounds the reads of ended followers one round runs.
	followVerifySlots = 16
	// checkpointCacheTTL is how long a checkpoint read stays cached for the
	// takeovers that resolve against it (a node loss brings many at once).
	checkpointCacheTTL = time.Minute
)

// followSet is the node's followers. gen counts the rounds that computed a
// checkpoint from it.
type followSet struct {
	mu  sync.Mutex
	gen uint64
	set map[*session]struct{}
}

// add puts s among the followers and returns the generation of the first
// round that counts it.
func (f *followSet) add(s *session) uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.set == nil {
		f.set = make(map[*session]struct{})
	}

	f.set[s] = struct{}{}

	return f.gen + 1
}

func (f *followSet) remove(s *session) {
	f.mu.Lock()
	delete(f.set, s)
	f.mu.Unlock()
}

// round starts a generation: its number and the followers it counts.
func (f *followSet) round() (uint64, []*session) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.gen++

	out := make([]*session, 0, len(f.set))
	for s := range f.set {
		out = append(out, s)
	}

	return f.gen, out
}

func (f *followSet) has(s *session) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	_, ok := f.set[s]

	return ok
}

// checkpointNode is the node's side of cursor checkpoints.
type checkpointNode struct {
	followers followSet

	// inc is this node's incarnation, the Unix nanoseconds of the sessions'
	// start: its checkpoint keys never overwrite those of an earlier run.
	inc int64

	// followRefresh and followLag: defaultFollowRefresh and
	// defaultFollowLag; tests may change them before Start.
	followRefresh, followLag time.Duration

	ckptMu    sync.Mutex
	ckptCache map[string]cachedCheckpoint

	// Counters for tests: checkpoint parts written, followers that joined,
	// records resolved against a checkpoint.
	checkpointWrites, follows, resolved atomic.Uint64
}

type cachedCheckpoint struct {
	cp *cluster.Checkpoint
	at time.Time
}

// followStep is one flush round's look at a tracked session s that serves a
// connection: it starts or stops following, bumping the record's generation
// either way so the round writes it. on is whether the node may follow now
// (Checkpoints.Enabled).
func (n *clusterNode) followStep(s *session, on bool, now time.Time) {
	lp := s.tt.livePos.Load()

	s.mu.Lock()
	defer s.mu.Unlock()

	c := s.cursorLocked(lp)
	seen := s.followSeen
	caught := c >= s.prevLive

	if caught {
		s.caughtAt = now
	}

	s.prevLive, s.followSeen = lp, true

	steady := on && s.mode == modeLive && !s.pinned
	epoch := s.epoch.Load()

	switch {
	case s.follow == nil:
		if !steady || !caught || !seen {
			return
		}

		g := n.followers.add(s)
		s.inFollow = true
		s.follow = &cluster.FollowRecord{
			Node: n.Config.NodeID, Inc: n.inc, Part: cluster.CheckpointPart(s.tenantID), Epoch: epoch, Gen: g,
		}
		s.gen++

		n.follows.Add(1)
	case !steady || now.Sub(s.caughtAt) > n.followLag || s.follow.Epoch != epoch:
		s.follow = nil
		s.gen++
	}
}

// refreshDue reports whether s, whose last record names a checkpoint, is due
// for a write of its cursor alone. s.mu is held.
func (n *clusterNode) refreshDueLocked(s *session, now time.Time) bool {
	every := n.followRefresh

	if tenth := every / 10; tenth > 0 {
		h := fnv.New32a()
		_, _ = h.Write([]byte(s.nsID))
		every -= time.Duration(h.Sum32()) % tenth
	}

	return now.Sub(s.savedAt) >= every
}

// followerWritten records the write of rec for s (s.mu held): what it named,
// and when. A write that names no checkpoint, of a session that no longer
// follows, takes s out of the followers.
func (n *clusterNode) followerWrittenLocked(s *session, rec *cluster.SessionRecord, now time.Time) {
	s.savedFollow = rec.Follow
	s.savedAt = now

	if rec.Follow == nil && s.follow == nil && s.inFollow {
		n.followers.remove(s)
		s.inFollow = false
	}
}

// checkpointRound computes this round's checkpoint from the followers and
// writes its parts, and checks the followers that ended or were lost
// (verifyFollower), on wg. A fenced node writes and reads nothing (ruling
// R31); the generation moves on all the same.
func (b *Broker) checkpointRound(wg *sync.WaitGroup) {
	n := b.cluster

	gen, members := n.followers.round()
	if len(members) == 0 || n.fenced.Load() {
		return
	}

	parts := make(map[int]*cluster.Checkpoint)

	var gone []*session

	for _, s := range members {
		n.sessMu.Lock()
		over := s.ended || s.lost
		n.sessMu.Unlock()

		lp := s.tt.livePos.Load()

		s.mu.Lock()
		c := s.cursorLocked(lp)
		s.mu.Unlock()

		part := cluster.CheckpointPart(s.tenantID)

		cp := parts[part]
		if cp == nil {
			cp = &cluster.Checkpoint{Node: n.Config.NodeID, Inc: n.inc, Part: part, Gen: gen, Tenants: make(map[string]uint64)}
			parts[part] = cp
		}

		if v, ok := cp.Tenants[s.tenantID]; !ok || c < v {
			cp.Tenants[s.tenantID] = c
		}

		if over {
			gone = append(gone, s)
		}
	}

	for _, cp := range parts {
		wg.Go(func() {
			ctx, cancel := context.WithTimeout(context.Background(), sessionWriteWait)
			defer cancel()

			if err := n.Checkpoints.Put(ctx, cp); err != nil {
				n.log.Warn("tether: cursor checkpoint not written; followers' records still hold a cursor",
					slog.Int("part", cp.Part), slog.Any("error", err))

				return
			}

			n.checkpointWrites.Add(1)
		})
	}

	slots := make(chan struct{}, followVerifySlots)

	for _, s := range gone {
		wg.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()

			n.verifyFollower(s)
		})
	}
}

// verifyFollower takes s, a follower that ended or was lost, out of the
// followers once its record no longer names this node's checkpoint at its
// epoch: the key is gone, at another epoch, or names none. It holds s's write
// lock, so no write of s is in flight while it reads. A read that fails
// leaves s where it is, for the next round.
func (n *clusterNode) verifyFollower(s *session) {
	s.wmu.Lock()
	defer s.wmu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), sessionWriteWait)
	defer cancel()

	rec, _, err := n.Sessions.Get(ctx, s.tenantID, s.rawID)

	switch {
	case errors.Is(err, tether.ErrNotFound):
	case err != nil:
		return
	case rec.Epoch == s.epoch.Load() && rec.Follows() && rec.Follow.Node == n.Config.NodeID && rec.Follow.Inc == n.inc:
		return
	}

	n.followers.remove(s)

	s.mu.Lock()
	s.inFollow = false
	s.mu.Unlock()
}

// checkpointFor returns the checkpoint f names, from the cache when it holds
// one of f's generation or later, nil when it cannot be read. Call it before
// the compare-and-set it resolves a record for: a checkpoint written before
// that counted the session, while one written after may not.
func (n *clusterNode) checkpointFor(ctx context.Context, f cluster.FollowRecord) *cluster.Checkpoint {
	key := f.Node + "." + strconv.FormatInt(f.Inc, 10) + "." + strconv.Itoa(f.Part)
	now := time.Now()

	n.ckptMu.Lock()

	if e, ok := n.ckptCache[key]; ok && e.cp.Gen >= f.Gen && now.Sub(e.at) < checkpointCacheTTL {
		n.ckptMu.Unlock()

		return e.cp
	}

	n.ckptMu.Unlock()

	cp, err := n.Checkpoints.Get(ctx, f)
	if err != nil {
		if !errors.Is(err, tether.ErrNotFound) {
			n.log.Info("tether: cursor checkpoint not read; resuming from the record's own cursor",
				slog.String("checkpoint", key), slog.Any("error", err))
		}

		return nil
	}

	n.ckptMu.Lock()
	defer n.ckptMu.Unlock()

	if n.ckptCache == nil {
		n.ckptCache = make(map[string]cachedCheckpoint)
	}

	for k, e := range n.ckptCache {
		if now.Sub(e.at) >= checkpointCacheTTL {
			delete(n.ckptCache, k)
		}
	}

	if e, ok := n.ckptCache[key]; !ok || cp.Gen >= e.cp.Gen {
		n.ckptCache[key] = cachedCheckpoint{cp: cp, at: now}
	}

	return cp
}

// resolve folds the checkpoint rec follows into it when cp is that
// checkpoint (cluster.SessionRecord.Resolve), and counts it.
func (n *clusterNode) resolve(tenantID string, rec *cluster.SessionRecord, cp *cluster.Checkpoint) *cluster.SessionRecord {
	if rec == nil {
		return nil
	}

	out, ok := rec.Resolve(tenantID, cp)
	if ok {
		n.resolved.Add(1)
	}

	return out
}
