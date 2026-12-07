package cluster

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

// oldPeer heartbeats into the members bucket the way a release from before
// the split layout does: no caps. It runs until stop.
type oldPeer struct {
	cancel context.CancelFunc
	done   chan struct{}
}

func startOldPeer(t *testing.T, n *memberNode, id string) *oldPeer {
	t.Helper()

	kv, err := n.conn.JS().KeyValue(tctx(t, 10*time.Second), n.cfg.MembersBucket())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &oldPeer{cancel: cancel, done: make(chan struct{})}
	started := time.Now().UTC()

	go func() {
		defer close(p.done)

		tick := time.NewTicker(testHeartbeat)
		defer tick.Stop()

		for seq := uint64(1); ; seq++ {
			data, _ := json.Marshal(map[string]any{"node_id": id, "started_at": started, "seq": seq})

			pctx, pcancel := context.WithTimeout(ctx, time.Second)
			_, _ = kv.Put(pctx, id, data)

			pcancel()

			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()

	t.Cleanup(p.stop)

	return p
}

func (p *oldPeer) stop() {
	p.cancel()
	<-p.done
}

// rawRecord reads the session key as it is, without its state.
func rawRecord(t *testing.T, s *Sessions, clientID string) *SessionRecord {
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

	cur, err := s.read(ctx, h, key)
	if err != nil {
		t.Fatal(err)
	}

	return cur.rec
}

// A node configured for the split layout writes sessions whole while a live
// peer cannot read the split layout, and split once every live peer can. The
// layout can change between two writes of one session, and the StateRev each
// write sets on the record keeps the next write from storing state where a
// whole record never reads it.
func TestSplitGateWaitsForEveryNode(t *testing.T) {
	cell := startMemberCell(t)
	n1 := cell.nodeOn(t, "n1", 0)

	cfg := n1.cfg
	cfg.SplitSessions = true

	s := NewSessions(n1.conn, cfg)
	s.GateSplit(n1.m)

	if NewMembers(n1.conn, cfg).allRead() {
		t.Fatal("a Members that has not started lets the split layout through")
	}

	// Every node of this release says it reads the split layout.
	n2 := cell.nodeOn(t, "n2", 1)
	eventually(t, 5*time.Second, "n1 to see n2", liveIs(n1.m, "n1", "n2"))

	if !n1.m.allRead() || !n2.m.allRead() {
		t.Fatal("two nodes of this release do not let the split layout through")
	}

	old := startOldPeer(t, n1, "n0")
	eventually(t, 5*time.Second, "n1 to see the old peer", liveIs(n1.m, "n0", "n1", "n2"))

	ctx := tctx(t, 60*time.Second)

	rec, rev, _, err := s.Acquire(ctx, testTenant, "gated", "n1")
	if err != nil {
		t.Fatal(err)
	}

	step := func(filter string, wantSplit bool) {
		t.Helper()

		rec.Subscriptions = subs(filter)

		if rev, err = s.UpdateState(ctx, testTenant, "gated", rev, rec); err != nil {
			t.Fatalf("%s: %v", filter, err)
		}

		if got := rec.StateRev > 0; got != wantSplit {
			t.Fatalf("%s: the write set StateRev %d, want split %v", filter, rec.StateRev, wantSplit)
		}

		if got := rawRecord(t, s, "gated").StateRev > 0; got != wantSplit {
			t.Fatalf("%s: the key holds split %v, want %v", filter, got, wantSplit)
		}

		if !wantSplit {
			if st := rawState(t, s, "gated"); st != nil {
				t.Fatalf("%s: a whole record kept its state key: %+v", filter, st)
			}
		}

		got, _, gerr := s.Get(ctx, testTenant, "gated")
		if gerr != nil || len(got.Subscriptions) != 1 || got.Subscriptions[0].Filter != filter {
			t.Fatalf("%s: Get = %+v, %v", filter, got, gerr)
		}
	}

	if rec.StateRev != 0 || rawRecord(t, s, "gated").StateRev != 0 {
		t.Fatalf("an acquire with an old peer live went out split: %+v", rec)
	}

	step("a/#", false)

	old.stop()
	eventually(t, testDeadAfter+3*time.Second, "the old peer to die", n1.m.allRead)

	step("b/#", true)

	before := rev
	step("c/#", true)

	if rev != before {
		t.Fatalf("a state write moved the session key from %d to %d", before, rev)
	}

	old = startOldPeer(t, n1, "n0")
	eventually(t, 5*time.Second, "the old peer to come back", func() bool { return !n1.m.allRead() })

	step("d/#", false)

	old.stop()
	eventually(t, testDeadAfter+3*time.Second, "the old peer to die again", n1.m.allRead)

	step("e/#", true)
}

// Nodes of this release put both capabilities in their heartbeats.
func TestHeartbeatListsSplitCapability(t *testing.T) {
	cell := startMemberCell(t)
	n1 := cell.nodeOn(t, "n1", 0)

	kv, err := n1.conn.JS().KeyValue(tctx(t, 10*time.Second), n1.cfg.MembersBucket())
	if err != nil {
		t.Fatal(err)
	}

	e, err := kv.Get(tctx(t, 10*time.Second), "n1")
	if err != nil {
		t.Fatal(err)
	}

	var hb heartbeat
	if err := json.Unmarshal(e.Value(), &hb); err != nil || !hb.has(capSplitSessions) || !hb.has(capCursorCheckpoints) {
		t.Fatalf("heartbeat %s, %v: no %q or %q", e.Value(), err, capSplitSessions, capCursorCheckpoints)
	}
}
