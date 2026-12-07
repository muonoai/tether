package broker

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/tenant"
)

// startCheckpointCell is startCluster with cursor checkpoints on every node
// (no Members, so no gate), a 100 ms flush and a 1 s follow lag.
func startCheckpointCell(t *testing.T, nodes int) *testCell {
	t.Helper()

	t1, t2 := newTenant(tenant.Limits{}), newTenant(tenant.Limits{})
	all := acl.Rules{Publish: []string{"#", "$app/#"}, Subscribe: []string{"#", "$app/#"}}

	c := startClusterWith(t, nodes, testConfig(),
		map[string]*auth.Identity{"u1": ident(t1, "u1"), "u2": ident(t2, "u2")},
		fakePerms{rules: map[string]acl.Rules{"u1": all, "u2": all}},
		func(b *Broker) {
			n := b.cluster
			cfg := n.Config
			cfg.CursorCheckpoints = true
			n.Checkpoints = cluster.NewCheckpoints(n.Conn, cfg)
			n.flushInterval = 100 * time.Millisecond
			n.followLag = time.Second
		})
	c.t1, c.t2 = t1, t2

	return c
}

// waitFollowing waits until clientID's record names node's checkpoint at its
// epoch, and returns it.
func waitFollowing(t *testing.T, c *testCell, tenantID, clientID, node string) *cluster.SessionRecord {
	t.Helper()

	var rec *cluster.SessionRecord

	eventually(t, clientID+" to follow "+node+"'s checkpoint", func() bool {
		r, err := sessionKey(t, c.nodes[0], tenantID, clientID)
		if err != nil || !r.Follows() || r.Follow.Node != node {
			return false
		}

		rec = r

		return true
	})

	return rec
}

// A session that keeps up with its tenant's log follows its node's
// checkpoint: its record is not written while its cursor moves, the
// checkpoint is. A takeover on another node folds the checkpoint in, so the
// new owner starts after what the session already got, where the record's own
// cursor would have sent it again.
func TestCheckpointResolvesTakeover(t *testing.T) {
	c := startCheckpointCell(t, 2)
	tid := c.t1.ID.String()

	s, _, err := connect5(t, c.addr(0), "fol", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, s, "fol/#", 1, false)

	rec := waitFollowing(t, c, tid, "fol", "n1")
	stored := rec.Cursor
	n0 := c.nodes[0].cluster

	pub, _, err := connect5(t, c.addr(1), "fol-pub", "u1", true)
	require.NoError(t, err)

	// Wait out any write the join's round still had going.
	time.Sleep(300 * time.Millisecond)

	writes := n0.sessionWrites.Load()

	for range 30 {
		require.Equal(t, byte(0), publishQ(t, pub, "other/x", "x", 1))
	}

	require.Equal(t, byte(0), publishQ(t, pub, "fol/x", "m1", 1))
	require.Equal(t, "m1", recvLog(t, s).Payload)

	seq := n0.trackIfAny(tid).lastMsg.Load()
	require.Greater(t, seq, stored+30)

	eventually(t, "the checkpoint to pass m1", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
		defer cancel()

		cp, gerr := c.nodes[1].cluster.Checkpoints.Get(ctx, *rec.Follow)

		return gerr == nil && cp.Gen >= rec.Follow.Gen && cp.Tenants[tid] >= seq
	})

	require.Equal(t, writes, n0.sessionWrites.Load(), "a following session's record was written for its cursor")

	cur, err := sessionKey(t, c.nodes[1], tid, "fol")
	require.NoError(t, err)
	require.Less(t, cur.Cursor, seq, "the record's own cursor moved")

	// Take the session over on n2.
	s2, ca, err := connect5(t, c.addr(1), "fol", "u1", false)
	require.NoError(t, err)
	require.True(t, ca.SessionPresent)
	require.EqualValues(t, 1, c.nodes[1].cluster.resolved.Load(), "the takeover did not resolve the checkpoint")

	require.Equal(t, byte(0), publishQ(t, pub, "fol/x", "m2", 1))
	require.Equal(t, "m2", recvLog(t, s2).Payload, "m1 came again: the checkpoint was not folded in")

	eventually(t, "n2 to store the resolved cursor", func() bool {
		r, gerr := sessionKey(t, c.nodes[0], tid, "fol")

		return gerr == nil && r.Owner == "n2" && r.Cursor >= seq
	})
}

// A follower that ended or was lost stays among the followers while its
// record still names the checkpoint at its epoch, since a takeover could still
// resolve it, and leaves once the record moved on.
func TestLostFollowerLeavesOnceRecordMoves(t *testing.T) {
	c := startCheckpointCell(t, 2)
	tid := c.t1.ID.String()
	n0 := c.nodes[0].cluster

	s, _, err := connect5(t, c.addr(0), "zomb", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, s, "zomb/#", 1, false)

	waitFollowing(t, c, tid, "zomb", "n1")

	sess := n0.sessionByID(namespacedID(tid, "zomb"))
	require.NotNil(t, sess)
	require.True(t, n0.followers.has(sess))

	n0.verifyFollower(sess)
	require.True(t, n0.followers.has(sess), "left the followers while its record named the checkpoint")

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	_, _, _, err = c.nodes[1].cluster.Sessions.Acquire(ctx, tid, "zomb", "n2")

	cancel()
	require.NoError(t, err)

	select {
	case d := <-s.disconnects:
		require.Equal(t, byte(0x8E), d.ReasonCode)
	case <-time.After(logWait):
		t.Fatal("still served on n1 after n2 took it")
	}

	eventually(t, "the lost follower to leave", func() bool { return !n0.followers.has(sess) })
}

// followStep: a session joins after a round that saw it caught up, with the
// generation of the next round and its epoch, and stops following when it
// lags for longer than followLag, leaves the live position, is turned off or
// changes epoch. Each change bumps the record's generation. A write that
// names no checkpoint takes it out of the followers only once it no longer
// follows.
func TestFollowStep(t *testing.T) {
	newNode := func() *clusterNode {
		n := &clusterNode{}
		n.Config.NodeID = "n1"
		n.inc = 7
		n.followLag = time.Second
		n.followRefresh = 10 * time.Minute

		return n
	}

	newSession := func() *session {
		s := &session{nsID: "t/c", tenantID: "t", tt: &tenantTrack{id: "t"}, mode: modeLive, out: make(map[uint16]uint64)}
		s.epoch.Store(3)
		s.tt.livePos.Store(10)

		return s
	}

	t0 := time.Now()
	at := func(d time.Duration) time.Time { return t0.Add(d) }

	t.Run("join and lag", func(t *testing.T) {
		n, s := newNode(), newSession()

		n.followStep(s, true, at(0))
		require.Nil(t, s.follow, "joined on its first round")

		n.followStep(s, true, at(time.Second))
		require.NotNil(t, s.follow)
		require.Equal(t, cluster.FollowRecord{Node: "n1", Inc: 7, Part: cluster.CheckpointPart("t"), Epoch: 3, Gen: 1}, *s.follow)
		require.EqualValues(t, 1, s.gen)
		require.True(t, n.followers.has(s))

		gen, members := n.followers.round()
		require.EqualValues(t, 1, gen)
		require.Equal(t, []*session{s}, members)

		// A delivery in flight that is not acknowledged: the live position
		// runs ahead of it.
		s.out[1] = 11

		for i, lp := range []uint64{20, 30, 40} {
			s.tt.livePos.Store(lp)
			n.followStep(s, true, at(time.Duration(2+i)*time.Second))
		}

		require.Nil(t, s.follow, "a session behind for 2 s still follows")
		require.EqualValues(t, 2, s.gen)
		require.True(t, n.followers.has(s), "left before a write said so")

		// A write that still named the checkpoint keeps it in.
		n.followerWrittenLocked(s, &cluster.SessionRecord{Follow: &cluster.FollowRecord{}}, at(5*time.Second))
		require.True(t, n.followers.has(s))

		n.followerWrittenLocked(s, &cluster.SessionRecord{}, at(5*time.Second))
		require.False(t, n.followers.has(s))
		require.False(t, s.inFollow)
	})

	for name, change := range map[string]func(*session) bool{
		"off":      func(*session) bool { return false },
		"replay":   func(s *session) bool { s.mode = modeReplay; return true },
		"pinned":   func(s *session) bool { s.pinned, s.pin = true, 10; return true },
		"handover": func(s *session) bool { s.epoch.Store(4); return true },
	} {
		t.Run(name, func(t *testing.T) {
			n, s := newNode(), newSession()

			n.followStep(s, true, at(0))
			n.followStep(s, true, at(time.Second))
			require.NotNil(t, s.follow)

			on := change(s)
			n.followStep(s, on, at(2*time.Second))
			require.Nil(t, s.follow)
		})
	}

	t.Run("refresh", func(t *testing.T) {
		n, s := newNode(), newSession()

		n.followStep(s, true, at(0))
		n.followStep(s, true, at(time.Second))

		rec := &cluster.SessionRecord{Follow: s.follow}
		s.savedGen = s.gen
		n.followerWrittenLocked(s, rec, at(time.Second))

		s.tt.livePos.Store(500)
		require.False(t, n.needsWrite(s, at(time.Minute)), "a follower was written for its cursor")
		require.True(t, n.needsWrite(s, at(11*time.Minute)), "a follower was not refreshed")

		s.gen++
		require.True(t, n.needsWrite(s, at(2*time.Minute)), "a follower's change was not written")
	})
}

// A client whose session follows a checkpoint and disconnects cleanly gets a
// last record that names none, and leaves the followers on its write.
func TestFollowerEndsWithExplicitCursor(t *testing.T) {
	c := startCheckpointCell(t, 1)
	tid := c.t1.ID.String()
	n0 := c.nodes[0].cluster

	s, _, err := connect5(t, c.addr(0), "ender", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, s, "end/#", 1, false)

	waitFollowing(t, c, tid, "ender", "n1")

	sess := n0.sessionByID(namespacedID(tid, "ender"))
	require.NotNil(t, sess)

	require.NoError(t, s.Disconnect(&paho.Disconnect{ReasonCode: 0}))
	waitOffline(t, c.nodes[0], tid, "ender")

	rec, err := sessionKey(t, c.nodes[0], tid, "ender")
	require.NoError(t, err)
	require.Nil(t, rec.Follow)
	require.False(t, n0.followers.has(sess))
}

// The node that reclaims a dead node's session folds the dead node's
// checkpoint into the record it writes back, so the session resumes after what
// it got, and the record no longer needs the dead node's checkpoint.
func TestDeadNodeReclaimResolvesCheckpoint(t *testing.T) {
	c := startLiveCellWith(t, 2, 1, func(b *Broker) {
		n := b.cluster
		cfg := n.Config
		cfg.CursorCheckpoints = true
		n.Checkpoints = cluster.NewCheckpoints(n.Conn, cfg)
		n.Checkpoints.Gate(n.Members)
		n.flushInterval = 100 * time.Millisecond
		n.followLag = time.Second
	})
	tid := c.t1.ID.String()

	p, _, err := connect5(t, c.addr(0), "p", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, p, "q/#", 1, false)

	var rec *cluster.SessionRecord

	eventuallyLive(t, "p to follow n1's checkpoint", func() bool {
		r, rerr := c.record(t, 1, "p")
		rec = r

		return rerr == nil && r.Follows() && r.Follow.Node == "n1"
	})

	pub, _, err := connect5(t, c.addr(1), "pub", "u1", true)
	require.NoError(t, err)

	require.Equal(t, byte(0), publishQ(t, pub, "q/0", "m0", 1))
	require.Equal(t, "m0", recvMsg(t, p).Payload)

	seq := c.nodes[0].cluster.trackIfAny(tid).lastMsg.Load()

	eventuallyLive(t, "the checkpoint to pass m0", func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
		defer cancel()

		cp, gerr := c.nodes[1].cluster.Checkpoints.Get(ctx, *rec.Follow)

		return gerr == nil && cp.Gen >= rec.Follow.Gen && cp.Tenants[tid] >= seq
	})

	c.cut()
	require.Equal(t, byte(0x88), disconnectedWith(t, p))

	for i := 1; i <= 3; i++ {
		require.Equal(t, byte(0), publishQ(t, pub, fmt.Sprintf("q/%d", i), fmt.Sprintf("m%d", i), 1))
	}

	eventuallyLive(t, "p's key reclaimed with the checkpoint folded in", func() bool {
		r, rerr := c.record(t, 1, "p")

		return rerr == nil && r.Owner == "" && r.Follow == nil && r.Cursor >= seq
	})

	p2, ca, err := connect5(t, c.addr(1), "p", "u1", false)
	require.NoError(t, err)
	require.True(t, ca.SessionPresent)

	for i := 1; i <= 3; i++ {
		require.Equal(t, fmt.Sprintf("m%d", i), recvMsg(t, p2).Payload)
	}

	noMoreMsgs(t, p2)
}
