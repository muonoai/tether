package cluster

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/muonoai/tether"
)

// splitOf is a Sessions over s's connection that writes the split layout.
func splitOf(s *Sessions) *Sessions {
	return &Sessions{c: s.c, bucket: s.bucket, split: true}
}

// rawState reads key's state key as it is, with no record to judge it by.
func rawState(t *testing.T, s *Sessions, clientID string) *stateRecord {
	t.Helper()

	ctx := tctx(t, 10*time.Second)

	h, err := s.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key, err := sessionKey(testTenant, clientID)
	if err != nil {
		t.Fatal(err)
	}

	st, err := s.readState(ctx, h, key)
	if err != nil {
		t.Fatal(err)
	}

	return st.st
}

func subs(filters ...string) []SubRecord {
	out := make([]SubRecord, 0, len(filters))
	for _, f := range filters {
		out = append(out, SubRecord{Filter: f, QoS: 1})
	}

	return out
}

func TestSplitRecordHelpers(t *testing.T) {
	rec := &SessionRecord{
		Owner: "n1", Epoch: 4, ExpirySeconds: 60, Will: &WillRecord{Topic: "w"},
		Subscriptions: subs("a/#"), Cursor: 9, DoneThrough: 11, Pending: []uint64{10},
		QoS2In: map[uint16]string{1: "s"}, QoS2Out: map[uint16]OutRecord{2: {Seq: 10}}, QoS2Done: []uint64{11},
	}

	own := ownershipOf(rec, 7)
	if own.StateRev != 7 || own.Subscriptions != nil || own.Pending != nil || own.QoS2In != nil || own.QoS2Out != nil ||
		own.QoS2Done != nil || own.Cursor != 9 || own.DoneThrough != 11 || own.Will == nil {
		t.Fatalf("ownershipOf = %+v", own)
	}

	if rec.Subscriptions == nil {
		t.Fatal("ownershipOf changed its argument")
	}

	st := stateOf(rec)
	st.Rev = 7

	if got := merge(own, st); !sameState(got, rec) || got.StateRev != 7 {
		t.Fatalf("merge with a current state = %+v", got)
	}

	st.Rev = 6
	if got := merge(own, st); got.Subscriptions != nil || got.Cursor != 9 || got.DoneThrough != 11 {
		t.Fatalf("merge with an older state = %+v, want the fresh state the record starts", got)
	}

	if got := merge(rec, st); got != rec {
		t.Fatal("merge of a whole record did not return it as it is")
	}

	other := *rec
	other.Cursor++

	if sameState(&other, rec) {
		t.Fatal("sameState missed a moved cursor")
	}

	other = *rec
	other.Owner, other.Epoch, other.Will = "n2", 5, nil

	if !sameState(&other, rec) {
		t.Fatal("sameState looked past the state")
	}

	if w := wholeOf(own); w.StateRev != 0 || own.StateRev != 7 {
		t.Fatalf("wholeOf = %+v (argument now %d)", w, own.StateRev)
	}
}

// A state write lands while the session's key is at the revision its writer
// holds, leaves the key's revision as it is, and fails as a lost CAS once
// another node took the key or deleted it.
func TestSplitStateWriteFencedOnKey(t *testing.T) {
	cell := startCell(t, 2)
	a, b := splitOf(cell[0]), splitOf(cell[1])
	ctx := tctx(t, 60*time.Second)

	rec, rev, _, err := a.Acquire(ctx, testTenant, "fence", "n1")
	if err != nil {
		t.Fatal(err)
	}

	if rec.StateRev == 0 {
		t.Fatal("a split acquire wrote a whole record")
	}

	rec.Subscriptions = subs("cmd/#")
	rec.Cursor = 5

	got, err := a.UpdateState(ctx, testTenant, "fence", rev, rec)
	if err != nil || got != rev {
		t.Fatalf("UpdateState = %d, %v; want the key's revision %d", got, err, rev)
	}

	cur, curRev, err := b.Get(ctx, testTenant, "fence")
	if err != nil || curRev != rev || cur.Cursor != 5 || len(cur.Subscriptions) != 1 {
		t.Fatalf("Get after a state write = %+v at %d, %v", cur, curRev, err)
	}

	took, takeRev, existed, err := b.Acquire(ctx, testTenant, "fence", "n2")
	if err != nil || !existed || took.Cursor != 5 || len(took.Subscriptions) != 1 {
		t.Fatalf("takeover = %+v, existed %v, %v", took, existed, err)
	}

	rec.Cursor = 6
	if _, err = a.UpdateState(ctx, testTenant, "fence", rev, rec); !errors.Is(err, ErrLostCAS) {
		t.Fatalf("old owner's state write after a takeover: %v, want ErrLostCAS", err)
	}

	if err = b.Delete(ctx, testTenant, "fence", takeRev); err != nil {
		t.Fatal(err)
	}

	took.Cursor = 7
	if _, err = b.UpdateState(ctx, testTenant, "fence", takeRev, took); !errors.Is(err, ErrLostCAS) {
		t.Fatalf("state write after a delete: %v, want ErrLostCAS", err)
	}

	if st := rawState(t, a, "fence"); st != nil {
		t.Fatalf("state key after a delete holds %+v", st)
	}
}

// State writes never reach the owned-sessions watch, whoever makes them;
// takeovers still do.
func TestSplitWatchSkipsStateWrites(t *testing.T) {
	cell := startCell(t, 2)
	a, b := splitOf(cell[0]), splitOf(cell[1])
	ctx := tctx(t, 60*time.Second)

	lost := make(chan string, 4)

	stop, err := a.WatchOwned(ctx, "n1", func(_, clientID string, _ *SessionRecord, _ bool) { lost <- clientID })
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	a.wmu.Lock()
	w := a.watchers[0]
	a.wmu.Unlock()

	base := w.consumed.Load()

	mine, mineRev, _, err := a.Acquire(ctx, testTenant, "mine", "n1")
	if err != nil {
		t.Fatal(err)
	}

	busy, busyRev, _, err := b.Acquire(ctx, testTenant, "busy", "n2")
	if err != nil {
		t.Fatal(err)
	}

	for i := range 50 {
		busy.Cursor = uint64(i + 1)
		mine.Cursor = uint64(i + 1)

		if _, err = b.UpdateState(ctx, testTenant, "busy", busyRev, busy); err != nil {
			t.Fatal(err)
		}

		if _, err = a.UpdateState(ctx, testTenant, "mine", mineRev, mine); err != nil {
			t.Fatal(err)
		}
	}

	if _, _, _, err = b.Acquire(ctx, testTenant, "last", "n2"); err != nil {
		t.Fatal(err)
	}

	// The two acquires before the writes and the one after: nothing else.
	deadline := time.Now().Add(5 * time.Second)
	for w.consumed.Load() < base+3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	time.Sleep(300 * time.Millisecond)

	if n := w.consumed.Load() - base; n != 3 {
		t.Fatalf("the watch read %d entries, want the 3 session key writes", n)
	}

	select {
	case id := <-lost:
		t.Fatalf("state writes fired for %q", id)
	default:
	}

	if _, _, _, err = b.Acquire(ctx, testTenant, "mine", "n2"); err != nil {
		t.Fatal(err)
	}

	select {
	case id := <-lost:
		if id != "mine" {
			t.Fatalf("lost %q, want mine", id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("a takeover of a split session did not fire")
	}
}

// A state write of the old owner that lands between a takeover's read and
// its compare-and-set is in the record the takeover returns: the takeover
// reads the state again once the old owner is fenced off. That holds for a
// taker on either layout, and a whole taker stores it in the record and
// purges the state key.
func TestSplitTakeoverKeepsRacingStateWrite(t *testing.T) {
	for _, taker := range []string{"split", "whole"} {
		t.Run(taker, func(t *testing.T) {
			cell := startCell(t, 2)
			a, b := splitOf(cell[0]), cell[1]

			if taker == "split" {
				b = splitOf(cell[1])
			}

			ctx := tctx(t, 60*time.Second)

			rec, rev, _, err := a.Acquire(ctx, testTenant, "race", "n1")
			if err != nil {
				t.Fatal(err)
			}

			rec.Subscriptions = subs("t/#")
			if _, err = a.UpdateState(ctx, testTenant, "race", rev, rec); err != nil {
				t.Fatal(err)
			}

			var raced error

			b.afterRead = func() {
				next := *rec
				next.QoS2Out = map[uint16]OutRecord{7: {Seq: 42, State: 1}}
				next.Cursor = 41
				_, raced = a.UpdateState(ctx, testTenant, "race", rev, &next)
			}

			took, prev, _, err := b.AcquireWith(ctx, testTenant, "race", "n2", func(p *SessionRecord) *SessionRecord {
				c := *p

				return &c
			})

			b.afterRead = nil

			if err != nil || raced != nil {
				t.Fatalf("takeover %v, racing write %v", err, raced)
			}

			for name, r := range map[string]*SessionRecord{"record": took, "previous record": prev} {
				if r.QoS2Out[7].Seq != 42 || r.Cursor != 41 || len(r.Subscriptions) != 1 {
					t.Fatalf("%s misses the old owner's last state write: %+v", name, r)
				}
			}

			cur, _, err := a.Get(ctx, testTenant, "race")
			if err != nil || cur.QoS2Out[7].Seq != 42 || cur.Owner != "n2" {
				t.Fatalf("Get after the takeover = %+v, %v", cur, err)
			}

			if taker == "whole" {
				if cur.StateRev != 0 {
					t.Fatalf("a whole takeover left StateRev %d", cur.StateRev)
				}

				if st := rawState(t, a, "race"); st != nil {
					t.Fatalf("a whole takeover left the state key: %+v", st)
				}
			}
		})
	}
}

// A takeover that starts a session fresh never reads an older session's
// state: not the one before it on the key, and not a state key left behind
// with no record at all.
func TestSplitFreshTakeoverIgnoresOldState(t *testing.T) {
	cell := startCell(t, 2)
	a, b := splitOf(cell[0]), splitOf(cell[1])
	ctx := tctx(t, 60*time.Second)

	rec, rev, _, err := a.Acquire(ctx, testTenant, "fresh", "n1")
	if err != nil {
		t.Fatal(err)
	}

	rec.Subscriptions = subs("old/#")
	if _, err = a.UpdateState(ctx, testTenant, "fresh", rev, rec); err != nil {
		t.Fatal(err)
	}

	clean := func(*SessionRecord) *SessionRecord { return &SessionRecord{Clean: true, Cursor: 100, DoneThrough: 100} }

	took, prev, _, err := b.AcquireWith(ctx, testTenant, "fresh", "n2", clean)
	if err != nil {
		t.Fatal(err)
	}

	if len(prev.Subscriptions) != 1 || took.Subscriptions != nil {
		t.Fatalf("clean takeover: previous %+v, record %+v", prev, took)
	}

	cur, _, err := a.Get(ctx, testTenant, "fresh")
	if err != nil || cur.Subscriptions != nil || cur.Cursor != 100 {
		t.Fatalf("Get after a clean takeover = %+v, %v; want no subscriptions and cursor 100", cur, err)
	}

	// A state key nothing points at, with a revision far ahead of the key's,
	// under a client ID whose key never had a message.
	h, err := a.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	key, _ := sessionKey(testTenant, "orphan")

	data, _ := json.Marshal(&stateRecord{Rev: 1 << 40, Subscriptions: subs("stale/#")})
	if _, err = a.c.js.Publish(ctx, h.prefix+stateKey(key), data); err != nil {
		t.Fatal(err)
	}

	orphan, _, existed, err := b.Acquire(ctx, testTenant, "orphan", "n2")
	if err != nil || existed || orphan.StateRev <= 1<<40 {
		t.Fatalf("create over an orphan state: %+v, existed %v, %v", orphan, existed, err)
	}

	if cur, _, err = a.Get(ctx, testTenant, "orphan"); err != nil || cur.Subscriptions != nil {
		t.Fatalf("Get over an orphan state = %+v, %v", cur, err)
	}
}

// Expire gives the state key a TTL too, so neither outlives the session.
func TestSplitExpireExpiresState(t *testing.T) {
	cell := startCell(t, 1)
	a := splitOf(cell[0])
	ctx := tctx(t, 60*time.Second)

	rec, rev, _, err := a.Acquire(ctx, testTenant, "exp", "n1")
	if err != nil {
		t.Fatal(err)
	}

	rec.Subscriptions = subs("e/#")
	if _, err = a.Expire(ctx, testTenant, "exp", rev, rec, time.Second); err != nil {
		t.Fatal(err)
	}

	if st := rawState(t, a, "exp"); st == nil || len(st.Subscriptions) != 1 {
		t.Fatalf("state after Expire = %+v", st)
	}

	deadline := time.Now().Add(15 * time.Second)

	for {
		_, _, gerr := a.Get(ctx, testTenant, "exp")
		if errors.Is(gerr, tether.ErrNotFound) && rawState(t, a, "exp") == nil {
			return
		}

		if time.Now().After(deadline) {
			t.Fatalf("after the TTL: Get %v, state %+v", gerr, rawState(t, a, "exp"))
		}

		time.Sleep(200 * time.Millisecond)
	}
}

// Nodes on different layouts share sessions: each resumes what the other
// wrote, a whole write purges the state key it no longer reads, and a split
// resume of a whole record moves its state to the state key.
func TestMixedLayoutsResumeEachOther(t *testing.T) {
	cell := startCell(t, 2)
	whole, split := cell[0], splitOf(cell[1])
	ctx := tctx(t, 60*time.Second)

	rec, rev, _, err := split.Acquire(ctx, testTenant, "mix", "n2")
	if err != nil {
		t.Fatal(err)
	}

	rec.Subscriptions = subs("s/#")
	rec.Cursor = 3

	if _, err = split.UpdateState(ctx, testTenant, "mix", rev, rec); err != nil {
		t.Fatal(err)
	}

	w, wRev, _, err := whole.Acquire(ctx, testTenant, "mix", "n1")
	if err != nil || w.StateRev != 0 || w.Cursor != 3 || len(w.Subscriptions) != 1 {
		t.Fatalf("whole takeover of a split session = %+v, %v", w, err)
	}

	if st := rawState(t, whole, "mix"); st != nil {
		t.Fatalf("a whole write left the state key %+v", st)
	}

	w.Subscriptions = append(w.Subscriptions, subs("w/#")...)
	w.Cursor = 4

	if _, err = whole.UpdateState(ctx, testTenant, "mix", wRev, w); err != nil {
		t.Fatal(err)
	}

	back, backRev, _, err := split.Acquire(ctx, testTenant, "mix", "n2")
	if err != nil || back.StateRev == 0 || back.Cursor != 4 || len(back.Subscriptions) != 2 {
		t.Fatalf("split takeover of a whole session = %+v, %v", back, err)
	}

	if st := rawState(t, split, "mix"); st == nil || st.Cursor != 4 {
		t.Fatalf("state key after a split resume of a whole record = %+v", st)
	}

	back.Cursor = 5
	if _, err = split.UpdateState(ctx, testTenant, "mix", backRev, back); err != nil {
		t.Fatal(err)
	}

	cur, _, err := whole.Get(ctx, testTenant, "mix")
	if err != nil || cur.Cursor != 5 || len(cur.Subscriptions) != 2 {
		t.Fatalf("whole node reading a split session = %+v, %v", cur, err)
	}

	// A whole node deleting a split session purges its state too.
	if err = whole.Delete(ctx, testTenant, "mix", backRev); err != nil {
		t.Fatal(err)
	}

	if st := rawState(t, whole, "mix"); st != nil {
		t.Fatalf("state key after a whole node's delete = %+v", st)
	}
}

// OwnedBy and Entries return split sessions with their state, and never take
// a state key for a session.
func TestSplitScansCarryState(t *testing.T) {
	cell := startCell(t, 1)
	a := splitOf(cell[0])
	ctx := tctx(t, 60*time.Second)

	ids := []string{"s1", "s2", "s3"}

	for i, id := range ids {
		rec, rev, _, err := a.Acquire(ctx, testTenant, id, "n1")
		if err != nil {
			t.Fatal(err)
		}

		rec.Cursor = uint64(10 + i)
		rec.Subscriptions = subs(id + "/#")

		if _, err = a.UpdateState(ctx, testTenant, id, rev, rec); err != nil {
			t.Fatal(err)
		}
	}

	check := func(name string, entries []SessionEntry, err error) {
		t.Helper()

		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}

		got := make([]string, 0, len(entries))

		for _, e := range entries {
			got = append(got, e.ClientID)

			i := slices.Index(ids, e.ClientID)
			if i < 0 || e.Record.Cursor != uint64(10+i) || len(e.Record.Subscriptions) != 1 ||
				e.Record.Subscriptions[0].Filter != e.ClientID+"/#" {
				t.Fatalf("%s: entry %s = %+v", name, e.ClientID, e.Record)
			}
		}

		slices.Sort(got)

		if !slices.Equal(got, ids) {
			t.Fatalf("%s found %v, want %v", name, got, ids)
		}
	}

	owned, err := a.OwnedBy(ctx, "n1")
	check("OwnedBy", owned, err)

	listed, err := a.Entries(ctx, testTenant)
	check("Entries", listed, err)
}

// A state write is refused when the session key is at any revision but the
// one it names, even while nobody else touches the key.
func TestSplitStateWriteStaleRevision(t *testing.T) {
	cell := startCell(t, 1)
	a := splitOf(cell[0])
	ctx := tctx(t, 30*time.Second)

	rec, rev, _, err := a.Acquire(ctx, testTenant, "stale", "n1")
	if err != nil {
		t.Fatal(err)
	}

	if _, err = a.UpdateState(ctx, testTenant, "stale", rev+1000, rec); !errors.Is(err, ErrLostCAS) {
		t.Fatalf("state write at a revision the key does not have: %v, want ErrLostCAS", err)
	}
}
