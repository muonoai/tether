package cluster

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
)

// checkpointsOf is the cell's Checkpoints on s's connection.
func checkpointsOf(s *Sessions, on bool) *Checkpoints {
	cfg := DefaultConfig()
	cfg.Cell = "c1"
	cfg.CursorCheckpoints = on

	return NewCheckpoints(s.c, cfg)
}

// Resolve raises the cursor to the checkpoint's value for the tenant only
// when the checkpoint is the one the record follows, of its generation or
// later, and the record is still at the epoch it followed at. What the record
// says was dealt with beyond the new cursor stays; what is at or below it
// goes.
func TestResolve(t *testing.T) {
	follow := &FollowRecord{Node: "n1", Inc: 42, Part: 3, Epoch: 5, Gen: 10}

	rec := func() *SessionRecord {
		f := *follow

		return &SessionRecord{
			Owner: "n1", Epoch: 5, Cursor: 100, DoneThrough: 120,
			Pending: []uint64{110, 130}, QoS2Done: []uint64{105, 125},
			Follow: &f,
		}
	}

	cp := func(mod func(*Checkpoint)) *Checkpoint {
		c := &Checkpoint{Node: "n1", Inc: 42, Part: 3, Gen: 10, Tenants: map[string]uint64{"t1": 115, "t2": 900}}
		if mod != nil {
			mod(c)
		}

		return c
	}

	t.Run("applies", func(t *testing.T) {
		in := rec()

		got, ok := in.Resolve("t1", cp(func(c *Checkpoint) { c.Gen = 11 }))
		if !ok {
			t.Fatal("not resolved")
		}

		if got.Cursor != 115 || got.DoneThrough != 120 || got.Follow != nil {
			t.Fatalf("cursor %d, done %d, follow %+v", got.Cursor, got.DoneThrough, got.Follow)
		}

		if !slices.Equal(got.Pending, []uint64{130}) || !slices.Equal(got.QoS2Done, []uint64{125}) {
			t.Fatalf("pending %v, qos2 done %v", got.Pending, got.QoS2Done)
		}

		if in.Cursor != 100 || in.Follow == nil || len(in.Pending) != 2 {
			t.Fatalf("Resolve changed its record: %+v", in)
		}
	})

	t.Run("raises done through", func(t *testing.T) {
		got, ok := rec().Resolve("t2", cp(nil))
		if !ok || got.Cursor != 900 || got.DoneThrough != 900 || got.Pending != nil || got.QoS2Done != nil {
			t.Fatalf("%v: %+v", ok, got)
		}
	})

	t.Run("never lowers", func(t *testing.T) {
		got, ok := rec().Resolve("t1", cp(func(c *Checkpoint) { c.Tenants["t1"] = 50 }))
		if !ok || got.Cursor != 100 || got.DoneThrough != 120 {
			t.Fatalf("%v: %+v", ok, got)
		}
	})

	for name, tc := range map[string]struct {
		tenant string
		rec    func(*SessionRecord)
		cp     *Checkpoint
	}{
		"no follow":        {"t1", func(r *SessionRecord) { r.Follow = nil }, cp(nil)},
		"no checkpoint":    {"t1", nil, nil},
		"older generation": {"t1", nil, cp(func(c *Checkpoint) { c.Gen = 9 })},
		"other node":       {"t1", nil, cp(func(c *Checkpoint) { c.Node = "n2" })},
		"other run":        {"t1", nil, cp(func(c *Checkpoint) { c.Inc = 43 })},
		"other part":       {"t1", nil, cp(func(c *Checkpoint) { c.Part = 4 })},
		"other tenant":     {"t3", nil, cp(nil)},
		"later epoch":      {"t1", func(r *SessionRecord) { r.Epoch = 6 }, cp(nil)},
	} {
		t.Run(name, func(t *testing.T) {
			in := rec()
			if tc.rec != nil {
				tc.rec(in)
			}

			got, ok := in.Resolve(tc.tenant, tc.cp)
			if ok || got != in {
				t.Fatalf("resolved: %+v", got)
			}
		})
	}
}

// The part of a tenant is stable and in range.
func TestCheckpointPart(t *testing.T) {
	seen := map[int]bool{}

	for _, tenant := range []string{"ttnt_a", "ttnt_b", "ttnt_c", "ttnt_d", "ttnt_e", "ttnt_f", "ttnt_g", "ttnt_h", "ttnt_i"} {
		p := CheckpointPart(tenant)
		if p < 0 || p >= CheckpointParts || p != CheckpointPart(tenant) {
			t.Fatalf("part of %s: %d", tenant, p)
		}

		seen[p] = true
	}

	if len(seen) < 2 {
		t.Fatalf("nine tenants in %d part", len(seen))
	}
}

// A checkpoint round-trips under its node, incarnation and part, and the
// next put replaces it. One never written is not found, and a key that
// cannot be made is refused.
func TestCheckpointsPutGet(t *testing.T) {
	cell := startCell(t, 2)
	a, b := checkpointsOf(cell[0], true), checkpointsOf(cell[1], true)
	ctx := tctx(t, 30*time.Second)

	f := FollowRecord{Node: "n1", Inc: 7, Part: 2, Epoch: 1, Gen: 3}

	if _, err := b.Get(ctx, f); !errors.Is(err, tether.ErrNotFound) {
		t.Fatalf("Get before Put = %v", err)
	}

	for gen := uint64(3); gen <= 4; gen++ {
		in := &Checkpoint{Node: "n1", Inc: 7, Part: 2, Gen: gen, Tenants: map[string]uint64{"t1": 10 * gen}}
		if err := a.Put(ctx, in); err != nil {
			t.Fatal(err)
		}
	}

	got, err := b.Get(ctx, f)
	if err != nil {
		t.Fatal(err)
	}

	if got.Gen != 4 || got.Tenants["t1"] != 40 || got.Node != "n1" || got.Inc != 7 || got.Part != 2 {
		t.Fatalf("got %+v", got)
	}

	// Another run of the node is another key.
	other := f
	other.Inc = 8

	if _, err := b.Get(ctx, other); !errors.Is(err, tether.ErrNotFound) {
		t.Fatalf("another incarnation: %v", err)
	}

	for _, bad := range []*Checkpoint{
		{Node: "", Inc: 7, Part: 0},
		{Node: "n.1", Inc: 7, Part: 0},
		{Node: "n1", Inc: 0, Part: 0},
		{Node: "n1", Inc: 7, Part: CheckpointParts},
		{Node: "n1", Inc: 7, Part: -1},
	} {
		if err := a.Put(ctx, bad); !errors.Is(err, tether.ErrInvalidInput) {
			t.Fatalf("Put %+v = %v", bad, err)
		}
	}
}

// Provision makes the cursors bucket: history 1, the replicas of the
// sessions bucket, and a checkpoint lives as long as the log keeps messages.
func TestProvisionCreatesCursorsBucket(t *testing.T) {
	cell := startCell(t, 1)
	ctx := tctx(t, 30*time.Second)

	cfg := DefaultConfig()
	cfg.Cell = "c1"

	if got := cfg.CursorsBucket(); got != "tether-cursors-c1" {
		t.Fatalf("CursorsBucket = %q", got)
	}

	kv, err := cell[0].c.JS().KeyValue(ctx, cfg.CursorsBucket())
	if err != nil {
		t.Fatal(err)
	}

	st, err := kv.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}

	sc := st.(*jetstream.KeyValueBucketStatus).StreamInfo().Config
	if st.History() != 1 || sc.Replicas != 3 || sc.MaxAge != time.Hour {
		t.Fatalf("history %d, replicas %d, max age %s", st.History(), sc.Replicas, sc.MaxAge)
	}

	if got := cursorsMaxAge(0); got != DefaultLogMaxAge {
		t.Fatalf("cursorsMaxAge(0) = %s", got)
	}
}

// Following is on only when configured, and under a gate only while every
// live node lists the capability.
func TestCheckpointsGate(t *testing.T) {
	cell := startMemberCell(t)
	n1 := cell.nodeOn(t, "n1", 0)

	cfg := n1.cfg
	cfg.CursorCheckpoints = true

	off := n1.cfg
	off.CursorCheckpoints = false

	if NewCheckpoints(n1.conn, off).Enabled() {
		t.Fatal("enabled without the setting")
	}

	k := NewCheckpoints(n1.conn, cfg)
	if !k.Enabled() {
		t.Fatal("not enabled without a gate")
	}

	k.Gate(n1.m)

	n2 := cell.nodeOn(t, "n2", 1)
	eventually(t, 5*time.Second, "n1 to see n2", liveIs(n1.m, "n1", "n2"))

	if !k.Enabled() || !n2.m.allHave(capCursorCheckpoints) {
		t.Fatal("two nodes of this release do not let following through")
	}

	old := startOldPeer(t, n1, "n0")
	eventually(t, 5*time.Second, "n1 to see the old peer", liveIs(n1.m, "n0", "n1", "n2"))

	if k.Enabled() {
		t.Fatal("following with a live node that cannot resolve checkpoints")
	}

	old.stop()
	eventually(t, testDeadAfter+3*time.Second, "the old peer to die", k.Enabled)
}

// A record that follows a checkpoint keeps it through both layouts, and the
// split layout keeps it with the state, off the session key.
func TestFollowRoundTripsBothLayouts(t *testing.T) {
	cell := startCell(t, 1)

	for _, split := range []bool{false, true} {
		s := cell[0]
		if split {
			s = splitOf(s)
		}

		id := "follow-whole"
		if split {
			id = "follow-split"
		}

		ctx := tctx(t, 30*time.Second)

		rec, rev, _, err := s.Acquire(ctx, testTenant, id, "n1")
		if err != nil {
			t.Fatal(err)
		}

		rec.Subscriptions = subs("a/#")
		rec.Cursor = 9
		rec.Follow = &FollowRecord{Node: "n1", Inc: 1, Part: 2, Epoch: rec.Epoch, Gen: 3}

		if rev, err = s.UpdateState(ctx, testTenant, id, rev, rec); err != nil {
			t.Fatal(err)
		}

		got, _, err := s.Get(ctx, testTenant, id)
		if err != nil {
			t.Fatal(err)
		}

		if !got.Follows() || *got.Follow != *rec.Follow || got.Cursor != 9 {
			t.Fatalf("split %v: %+v, follow %+v", split, got, got.Follow)
		}

		raw := rawRecord(t, s, id)
		if split && (raw.Follow != nil || rawState(t, s, id).Follow == nil) {
			t.Fatalf("split: key %+v, state %+v", raw.Follow, rawState(t, s, id).Follow)
		}

		if !split && raw.Follow == nil {
			t.Fatal("whole: no follow on the key")
		}

		// A takeover keeps the state as it was, follow and all, and the
		// new epoch stops it counting.
		next, _, _, err := s.AcquireWith(ctx, testTenant, id, "n2", func(p *SessionRecord) *SessionRecord {
			r := *p

			return &r
		})
		if err != nil {
			t.Fatal(err)
		}

		if next.Follows() || next.Follow == nil {
			t.Fatalf("split %v: after a takeover follows %v, %+v", split, next.Follows(), next.Follow)
		}

		if split && next.StateRev != rec.StateRev {
			t.Fatalf("split takeover did not resume the state: StateRev %d, was %d", next.StateRev, rec.StateRev)
		}

		_ = rev
	}
}
