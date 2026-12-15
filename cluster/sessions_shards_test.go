package cluster

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cluster/clustertest"
)

const testShards = 4

// startShardCell is startCell with the cell provisioned for testShards
// shards: every Sessions is configured for them, and none has started its
// layout (StartShards).
func startShardCell(t *testing.T, nodes int) []*Sessions {
	t.Helper()

	nc := clustertest.StartCluster(t, 3)
	urls := nc.URLs()
	out := make([]*Sessions, 0, nodes)

	for i := range nodes {
		cfg := DefaultConfig()
		cfg.Enabled = true
		cfg.NodeID = fmt.Sprintf("n%d", i+1)
		cfg.Cell = "c1"
		cfg.Mode = ModeExternal
		cfg.URLs = []string{urls[i%len(urls)]}
		cfg.Replicas = 3
		cfg.SessionShards = testShards

		c, err := Connect(tctx(t, 20*time.Second), cfg, nil)
		if err != nil {
			t.Fatal(err)
		}

		t.Cleanup(c.Close)

		if i == 0 {
			if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
				t.Fatal(err)
			}

			nc.WaitInterest(t, cellSubjects(cfg)...)
		}

		out = append(out, NewSessions(c, cfg))
	}

	return out
}

// unsharded is a Sessions over s's connection configured for one bucket.
func unsharded(s *Sessions) *Sessions {
	cfg := s.cfg
	cfg.SessionShards = 0

	return NewSessions(s.c, cfg)
}

// startShards starts s's layout and stops it when the test ends.
func startShards(t *testing.T, s *Sessions) {
	t.Helper()

	stop, err := s.StartShards(tctx(t, 30*time.Second))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(stop)
}

// waitLayout waits until every s has adopted the layout.
func waitLayout(t *testing.T, ss ...*Sessions) {
	t.Helper()

	eventually(t, 10*time.Second, "the layout", func() bool {
		for _, s := range ss {
			if s.shards.Load() == nil {
				return false
			}
		}

		return true
	})
}

// rawIn reads clientID's record as the bucket at loc holds it, forward
// records included, and its state when it is split.
func rawIn(t *testing.T, s *Sessions, loc int, clientID string) (sessionRead, stateRead) {
	t.Helper()

	ctx := tctx(t, 10*time.Second)

	h, err := s.handlesAt(ctx, loc)
	if err != nil {
		t.Fatal(err)
	}

	cur, st, err := s.readSession(ctx, h, keyOf(t, clientID))
	if err != nil {
		t.Fatal(err)
	}

	return cur, st
}

// keyOf is clientID's session key in testTenant.
func keyOf(t *testing.T, clientID string) string {
	t.Helper()

	key, err := sessionKey(testTenant, clientID)
	if err != nil {
		t.Fatal(err)
	}

	return key
}

func locOf(t *testing.T, clientID string) int {
	t.Helper()

	return 1 + shardOf(keyOf(t, clientID), testShards)
}

// Revisions name their bucket in the top bits, the old bucket's are plain
// sequences, and a key's shard is stable and in range.
func TestShardRevisionsAndKeys(t *testing.T) {
	for _, tc := range []struct {
		loc int
		seq uint64
	}{{0, 1}, {0, revMask}, {1, 7}, {MaxSessionShards, revMask}} {
		loc, seq := untagRev(tagRev(tc.loc, tc.seq))
		if loc != tc.loc || seq != tc.seq {
			t.Fatalf("tag(%d, %d) came back as (%d, %d)", tc.loc, tc.seq, loc, seq)
		}
	}

	if tagRev(0, 42) != 42 {
		t.Fatal("the old bucket's revisions are not plain sequences")
	}

	seen := map[int]bool{}

	for i := range 64 {
		key := keyOf(t, fmt.Sprintf("c%d", i))

		got := shardOf(key, testShards)
		if got < 0 || got >= testShards || got != shardOf(key, testShards) {
			t.Fatalf("shard of %s: %d", key, got)
		}

		seen[got] = true
	}

	if len(seen) != testShards {
		t.Fatalf("64 keys in %d of %d shards", len(seen), testShards)
	}

	cfg := DefaultConfig()
	cfg.Cell = "C1"

	if got := cfg.ShardBucket(8, 3); got != "tether-sessions-c1-8-3" {
		t.Fatalf("ShardBucket = %q", got)
	}
}

// Validate takes 0 to MaxSessionShards shards.
func TestSessionShardsValidate(t *testing.T) {
	for n, ok := range map[int]bool{-1: false, 0: true, 1: true, 8: true, MaxSessionShards: true, MaxSessionShards + 1: false} {
		cfg := memberConfig("n1", "nats://127.0.0.1:4222")
		cfg.SessionShards = n

		if err := cfg.Validate(); (err == nil) != ok {
			t.Fatalf("session_shards %d: %v", n, err)
		}
	}
}

// Provision makes one bucket per shard, configured like the sessions bucket.
func TestProvisionCreatesShards(t *testing.T) {
	cell := startShardCell(t, 1)
	ctx := tctx(t, 30*time.Second)

	for i := range testShards {
		kv, err := cell[0].c.JS().KeyValue(ctx, cell[0].cfg.ShardBucket(testShards, i))
		if err != nil {
			t.Fatal(err)
		}

		st, err := kv.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}

		sc := st.(*jetstream.KeyValueBucketStatus).StreamInfo().Config
		if st.History() != 1 || sc.Replicas != 3 || sc.SubjectDeleteMarkerTTL != limitMarkerTTL {
			t.Fatalf("shard %d: history %d, replicas %d, marker ttl %s", i, st.History(), sc.Replicas, sc.SubjectDeleteMarkerTTL)
		}
	}
}

// With no gate, the first node configured for shards writes the layout and
// the others adopt it. A new session goes into its shard, and every call
// takes the revision that names it: Get, Update, UpdateState, Expire, the
// scans and Delete.
func TestShardedSessionLifecycle(t *testing.T) {
	cell := startShardCell(t, 2)
	a, b := cell[0], cell[1]

	startShards(t, a)
	startShards(t, b)
	waitLayout(t, a, b)

	if a.shards.Load().n != testShards {
		t.Fatalf("layout of %d shards", a.shards.Load().n)
	}

	ctx := tctx(t, 30*time.Second)
	id := "life"
	loc := locOf(t, id)

	rec, rev, existed, err := a.Acquire(ctx, testTenant, id, "n1")
	if err != nil || existed {
		t.Fatal(existed, err)
	}

	if got, _ := untagRev(rev); got != loc {
		t.Fatalf("acquired in bucket %d, want %d", got, loc)
	}

	if old, _ := rawIn(t, a, 0, id); old.state != stateAbsent {
		t.Fatalf("the old bucket holds the new session: %+v", old)
	}

	rec.Subscriptions = subs("a/#")
	rec.Cursor = 5

	if rev, err = a.Update(ctx, testTenant, id, rev, rec); err != nil {
		t.Fatal(err)
	}

	rec.Cursor = 6

	if _, err = splitOf(a).UpdateState(ctx, testTenant, id, rev, rec); err == nil {
		t.Fatal("a Sessions without the layout wrote a shard's revision")
	}

	if rev, err = a.UpdateState(ctx, testTenant, id, rev, rec); err != nil {
		t.Fatal(err)
	}

	got, grev, err := b.Get(ctx, testTenant, id)
	if err != nil || grev != rev || got.Cursor != 6 || len(got.Subscriptions) != 1 {
		t.Fatalf("Get: %+v at %d (want %d), %v", got, grev, rev, err)
	}

	for name, scan := range map[string]func() ([]SessionEntry, error){
		"entries":  func() ([]SessionEntry, error) { return b.Entries(ctx, testTenant) },
		"owned by": func() ([]SessionEntry, error) { return b.OwnedBy(ctx, "n1") },
	} {
		es, serr := scan()
		if serr != nil || len(es) != 1 || es[0].ClientID != id || es[0].Revision != rev {
			t.Fatalf("%s: %+v, %v", name, es, serr)
		}
	}

	if rev, err = a.Expire(ctx, testTenant, id, rev, rec, time.Hour); err != nil {
		t.Fatal(err)
	}

	if err = a.Delete(ctx, testTenant, id, rev); err != nil {
		t.Fatal(err)
	}

	if _, _, err = b.Get(ctx, testTenant, id); !errors.Is(err, tether.ErrNotFound) {
		t.Fatalf("Get after Delete: %v", err)
	}
}

// A session in the old bucket moves to its shard when it is next acquired.
// The forward record fences the old owner, whose watch reports the mover
// took it, and the shard gets the session with its final state, a state
// write that raced the move included. The old key and state key go.
func TestShardMoveOnAcquire(t *testing.T) {
	cell := startShardCell(t, 2)
	a, b := cell[0], cell[1]

	// Before the layout: n1 runs two sessions in the old bucket, one whole
	// and one split.
	oldA := unsharded(a)
	oldSplit := splitOf(oldA)
	ctx := tctx(t, 60*time.Second)

	type held struct {
		rec *SessionRecord
		rev uint64
	}

	sessions := map[string]held{}

	for _, id := range []string{"whole", "split"} {
		s := oldA
		if id == "split" {
			s = oldSplit
		}

		rec, rev, _, err := s.Acquire(ctx, testTenant, id, "n1")
		if err != nil {
			t.Fatal(err)
		}

		rec.Subscriptions = subs("t/" + id)
		rec.Cursor = 10

		if rev, err = s.Update(ctx, testTenant, id, rev, rec); err != nil {
			t.Fatal(err)
		}

		sessions[id] = held{rec, rev}
	}

	var (
		mu   sync.Mutex
		lost = map[string]*SessionRecord{}
	)

	stop, err := oldA.WatchOwned(ctx, "n1", func(_, clientID string, rec *SessionRecord, deleted bool) {
		mu.Lock()
		defer mu.Unlock()

		if !deleted {
			lost[clientID] = rec
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	startShards(t, b)
	waitLayout(t, b)

	// The split session's owner writes its state once more after b's first
	// read: the move must keep it.
	b.afterRead = func() {
		h := sessions["split"]
		h.rec.Cursor = 11

		if _, err := oldSplit.UpdateState(ctx, testTenant, "split", h.rev, h.rec); err != nil {
			t.Errorf("the racing state write: %v", err)
		}

		b.afterRead = nil
	}

	for _, id := range []string{"split", "whole"} {
		next, prev, rev, err := b.AcquireWith(ctx, testTenant, id, "n2", func(p *SessionRecord) *SessionRecord {
			c := *p

			return &c
		})
		if err != nil {
			t.Fatal(id, err)
		}

		wantCursor := uint64(10)
		if id == "split" {
			wantCursor = 11
		}

		if prev == nil || prev.Owner != "n1" || prev.Cursor != wantCursor {
			t.Fatalf("%s: prev %+v", id, prev)
		}

		if next.Owner != "n2" || next.Epoch != prev.Epoch+1 || next.Cursor != wantCursor || next.Moved {
			t.Fatalf("%s: next %+v", id, next)
		}

		if loc, _ := untagRev(rev); loc != locOf(t, id) {
			t.Fatalf("%s: acquired in bucket %d", id, loc)
		}

		in, _ := rawIn(t, b, locOf(t, id), id)
		if in.state != stateLive || in.rec.Owner != "n2" || in.rec.Cursor != wantCursor || len(in.rec.Subscriptions) != 1 {
			t.Fatalf("%s: shard holds %+v", id, in.rec)
		}

		if old, st := rawIn(t, b, 0, id); old.state == stateLive || st.st != nil {
			t.Fatalf("%s: the old bucket still holds %+v, state %+v", id, old.rec, st.st)
		}

		h := sessions[id]
		if _, err := oldA.Update(ctx, testTenant, id, h.rev, h.rec); !errors.Is(err, ErrLostCAS) {
			t.Fatalf("%s: the old owner's write after the move: %v", id, err)
		}
	}

	eventually(t, 5*time.Second, "n1's watch to report both moves", func() bool {
		mu.Lock()
		defer mu.Unlock()

		return len(lost) == 2
	})

	mu.Lock()
	defer mu.Unlock()

	for id, rec := range lost {
		if rec == nil || rec.Owner != "n2" || rec.Moved {
			t.Fatalf("%s: reported %+v", id, rec)
		}
	}
}

// halfMover is the node halfMove's forward records name.
const halfMover = "n3"

// halfMove leaves id the way a mover that died between its two writes does:
// a forward record for halfMover in the old bucket, nothing in the shard.
func halfMove(t *testing.T, s *Sessions, id string) *SessionRecord {
	t.Helper()

	ctx := tctx(t, 30*time.Second)
	old := unsharded(s)

	rec, rev, _, err := old.Acquire(ctx, testTenant, id, "n1")
	if err != nil {
		t.Fatal(err)
	}

	rec.Subscriptions = subs("half/" + id)
	rec.Cursor = 21

	if rev, err = old.Update(ctx, testTenant, id, rev, rec); err != nil {
		t.Fatal(err)
	}

	h, err := s.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = s.write(ctx, h, keyOf(t, id), forwardOf(rec, halfMover), rev, forwardTTL); err != nil {
		t.Fatal(err)
	}

	return rec
}

// A forward with nothing in the shard is a move that stopped halfway: the
// next reader finishes it, whether it reads one session or scans for a dead
// node's.
func TestShardFinishesHalfMove(t *testing.T) {
	cell := startShardCell(t, 2)
	a, b := cell[0], cell[1]

	startShards(t, a)
	startShards(t, b)
	waitLayout(t, a, b)

	ctx := tctx(t, 30*time.Second)

	halfMove(t, a, "get")

	rec, rev, err := b.Get(ctx, testTenant, "get")
	if err != nil {
		t.Fatal(err)
	}

	if loc, _ := untagRev(rev); loc != locOf(t, "get") || rec.Owner != "n3" || rec.Epoch != 2 || rec.Cursor != 21 || rec.Moved {
		t.Fatalf("Get finished the move to %+v in bucket %d", rec, loc)
	}

	if old, _ := rawIn(t, b, 0, "get"); old.state == stateLive {
		t.Fatalf("the forward is still there: %+v", old.rec)
	}

	halfMove(t, a, "scan")

	es, err := b.OwnedBy(ctx, "n3")
	if err != nil {
		t.Fatal(err)
	}

	ids := make([]string, 0, len(es))
	for _, e := range es {
		ids = append(ids, e.ClientID)

		if loc, _ := untagRev(e.Revision); loc != locOf(t, e.ClientID) || e.Record.Moved {
			t.Fatalf("OwnedBy returned %+v", e)
		}
	}

	slices.Sort(ids)

	if !slices.Equal(ids, []string{"get", "scan"}) {
		t.Fatalf("OwnedBy(n3) = %v", ids)
	}

	// An acquire finishes it too, then takes it over in the shard.
	halfMove(t, a, "acq")

	next, prev, _, err := b.AcquireWith(ctx, testTenant, "acq", "n2", func(p *SessionRecord) *SessionRecord {
		c := *p

		return &c
	})
	if err != nil || prev == nil || prev.Owner != "n3" || next.Epoch != 3 || next.Cursor != 21 {
		t.Fatalf("acquire after a half move: next %+v, prev %+v, %v", next, prev, err)
	}
}

// A forward left behind after the shard's record was deleted does not bring
// the session back.
func TestShardStaleForwardStaysDead(t *testing.T) {
	cell := startShardCell(t, 1)
	a := cell[0]

	startShards(t, a)
	waitLayout(t, a)

	ctx := tctx(t, 30*time.Second)
	rec := halfMove(t, a, "stale")

	_, rev, err := a.Get(ctx, testTenant, "stale") // finishes the move
	if err != nil {
		t.Fatal(err)
	}

	if err = a.Delete(ctx, testTenant, "stale", rev); err != nil {
		t.Fatal(err)
	}

	// The mover's forward, as if it could not delete it.
	h, err := a.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key := keyOf(t, "stale")

	cur, err := a.read(ctx, h, key)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = a.write(ctx, h, key, forwardOf(rec, "n3"), cur.rev, forwardTTL); err != nil {
		t.Fatal(err)
	}

	if _, _, err = a.Get(ctx, testTenant, "stale"); !errors.Is(err, tether.ErrNotFound) {
		t.Fatalf("Get over a stale forward: %v", err)
	}

	_, prev, _, err := a.AcquireWith(ctx, testTenant, "stale", "n1", func(*SessionRecord) *SessionRecord { return new(SessionRecord) })
	if err != nil || prev != nil {
		t.Fatalf("acquire over a stale forward: prev %+v, %v", prev, err)
	}
}

// Under a gate: no layout while a live node cannot read shards. Once one is
// written, a new session waits until every live node reports it, while a
// session in the old bucket is still taken over there; once all report it,
// new sessions go into the shards and old ones move.
func TestShardGateAndReports(t *testing.T) {
	cell := startMemberCell(t)

	shardCfg := func(n *memberNode) Config {
		cfg := n.cfg
		cfg.SessionShards = testShards

		return cfg
	}

	n1 := cell.nodeOn(t, "n1", 0)

	// The shard buckets: memberConfig provisions none.
	if err := Provision(tctx(t, 30*time.Second), n1.conn, shardCfg(n1), time.Hour); err != nil {
		t.Fatal(err)
	}

	old := startOldPeer(t, n1, "n9")
	eventually(t, 5*time.Second, "n1 to see the old peer", liveIs(n1.m, "n1", "n9"))

	a := NewSessions(n1.conn, shardCfg(n1))
	a.GateSplit(n1.m)
	startShards(t, a)

	ctx := tctx(t, 60*time.Second)

	// A session made before any layout.
	if _, _, _, err := a.Acquire(ctx, testTenant, "before", "n1"); err != nil {
		t.Fatal(err)
	}

	time.Sleep(5 * testHeartbeat)

	if a.shards.Load() != nil {
		t.Fatal("wrote the layout while a live node cannot read shards")
	}

	// n2 runs this release but has not started its layout, so it reports
	// none.
	n2 := cell.nodeOn(t, "n2", 1)
	b := NewSessions(n2.conn, n2.cfg)
	b.GateSplit(n2.m)

	old.stop()
	eventually(t, testDeadAfter+3*time.Second, "the layout", func() bool { return a.shards.Load() != nil })

	if !slices.Contains(nodeCaps, capSessionShards) {
		t.Fatal("this release does not list session_shards")
	}

	short, cancel := context.WithTimeout(ctx, 10*testHeartbeat)
	defer cancel()

	if _, _, _, err := a.Acquire(short, testTenant, "waits", "n1"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("a new session while n2 reports no layout: %v", err)
	}

	_, rev, _, err := a.Acquire(ctx, testTenant, "before", "n1")
	if err != nil {
		t.Fatal(err)
	}

	if loc, _ := untagRev(rev); loc != 0 {
		t.Fatalf("moved to bucket %d before every node reports the layout", loc)
	}

	startShards(t, b)
	eventually(t, 5*time.Second, "every node to report the layout", func() bool { return n1.m.allSeeShards(testShards) })

	for _, id := range []string{"waits", "before"} {
		_, rev, _, err := a.Acquire(ctx, testTenant, id, "n1")
		if err != nil {
			t.Fatal(id, err)
		}

		if loc, _ := untagRev(rev); loc != locOf(t, id) {
			t.Fatalf("%s: in bucket %d once every node reports the layout", id, loc)
		}
	}
}

// A WatchOwned started before the layout watches the shards once it is
// adopted, and reports a takeover there.
func TestWatchOwnedAddsShards(t *testing.T) {
	cell := startShardCell(t, 2)
	a, b := cell[0], cell[1]
	ctx := tctx(t, 30*time.Second)

	fired := make(chan *SessionRecord, 1)

	stop, err := a.WatchOwned(ctx, "n1", func(_, _ string, rec *SessionRecord, _ bool) { fired <- rec })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	startShards(t, a)
	startShards(t, b)
	waitLayout(t, a, b)

	if _, _, _, err = a.Acquire(ctx, testTenant, "w", "n1"); err != nil {
		t.Fatal(err)
	}

	if _, _, _, err = b.Acquire(ctx, testTenant, "w", "n2"); err != nil {
		t.Fatal(err)
	}

	select {
	case rec := <-fired:
		if rec == nil || rec.Owner != "n2" {
			t.Fatalf("reported %+v", rec)
		}
	case <-ctx.Done():
		t.Fatal("no takeover reported from the shard")
	}
}

// The old bucket retires once only the layout is left in it, and the
// layout says so.
func TestShardOldBucketRetires(t *testing.T) {
	cell := startShardCell(t, 1)
	a := cell[0]
	ctx := tctx(t, 30*time.Second)

	_, rev, _, err := unsharded(a).Acquire(ctx, testTenant, "r", "n1")
	if err != nil {
		t.Fatal(err)
	}

	startShards(t, a)
	waitLayout(t, a)

	h, err := a.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	a.checkRetired(ctx, h)

	if a.shards.Load().retired.Load() {
		t.Fatal("retired with a session left in the old bucket")
	}

	if err = a.Delete(ctx, testTenant, "r", rev); err != nil {
		t.Fatal(err)
	}

	// The delete's marker lives a minute: purge it the way its expiry would.
	if err = h.kv.Purge(ctx, keyOf(t, "r")); err != nil {
		t.Fatal(err)
	}

	stream, err := a.c.JS().Stream(ctx, kvStreamPrefix+a.bucket)
	if err != nil {
		t.Fatal(err)
	}

	if err = stream.Purge(ctx, jetstream.WithPurgeSubject(h.prefix+keyOf(t, "r"))); err != nil {
		t.Fatal(err)
	}

	a.checkRetired(ctx, h)

	if !a.shards.Load().retired.Load() {
		t.Fatal("not retired once only the layout is left")
	}

	e, err := h.kv.Get(ctx, layoutKey)
	if err != nil || string(e.Value()) != `{"shards":4,"retired":true}` {
		t.Fatalf("layout %s, %v", e.Value(), err)
	}
}
