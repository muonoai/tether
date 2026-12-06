package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// slowReaper makes every node's reaper delete one key back to back and then
// one every ten seconds, so a test sees what waits in the queue.
func slowReaper(b *Broker) {
	b.cluster.reapRate = 0.1
	b.cluster.reapBurst = 0
}

// startReapCell is startControlCell with slowReaper on every node.
func startReapCell(t *testing.T, nodes int) *testCell {
	t.Helper()

	t1, t2 := newTenant(tenant.Limits{}), newTenant(tenant.Limits{})
	all := acl.Rules{Publish: []string{"#", "$app/#"}, Subscribe: []string{"#", "$app/#"}}

	c := buildCell(t, nil, nodes, testConfig(),
		map[string]*auth.Identity{"u1": ident(t1, "u1"), "u2": ident(t2, "u2")},
		fakePerms{rules: map[string]acl.Rules{"u1": all, "u2": all}}, slowReaper, nil, true)
	c.t1, c.t2 = t1, t2

	return c
}

// endClean connects a clean session on addr and disconnects it normally.
func endClean(t *testing.T, addr, clientID string) {
	t.Helper()

	cl, _, err := connect5(t, addr, clientID, "u1", true)
	require.NoError(t, err)
	require.NoError(t, cl.Disconnect(&paho.Disconnect{ReasonCode: 0}))
}

// keyGone reports whether the key of tenantID's clientID is gone.
func keyGone(t *testing.T, b *Broker, tenantID, clientID string) bool {
	t.Helper()

	_, err := sessionKey(t, b, tenantID, clientID)

	return errors.Is(err, tether.ErrNotFound)
}

// The keys of clean sessions without a will go through the reaper: after
// its burst, one per interval, so a mass disconnect does not send every
// delete into the cell at once.
func TestReaperPacesCleanKeys(t *testing.T) {
	t1 := newTenant(tenant.Limits{})
	all := acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}
	c := startClusterWith(t, 1, testConfig(), map[string]*auth.Identity{"u1": ident(t1, "u1")},
		fakePerms{rules: map[string]acl.Rules{"u1": all}}, func(b *Broker) {
			b.cluster.reapRate, b.cluster.reapBurst = 2, 1
		})
	a := c.nodes[0]
	tid := t1.ID.String()

	ids := []string{"p1", "p2", "p3", "p4", "p5", "p6"}
	clients := make([]*client5, 0, len(ids))

	for _, id := range ids {
		cl, _, err := connect5(t, c.addr(0), id, "u1", true)
		require.NoError(t, err)

		clients = append(clients, cl)
	}

	for _, cl := range clients {
		require.NoError(t, cl.Disconnect(&paho.Disconnect{ReasonCode: 0}))
	}

	// Two back to back (the burst and the first token), then one every
	// 500 ms.
	time.Sleep(300 * time.Millisecond)

	left := 0

	for _, id := range ids {
		if !keyGone(t, a, tid, id) {
			left++
		}
	}

	require.GreaterOrEqual(t, left, 3, "the deletes were not paced")

	eventually(t, "every key to go", func() bool {
		for _, id := range ids {
			if !keyGone(t, a, tid, id) {
				return false
			}
		}

		return true
	})

	require.Equal(t, uint64(len(ids)), a.cluster.reaped.Load())
}

// A client that connects again before the reaper reaches its key takes the
// key out of the queue: the key is not deleted under it.
func TestReaperSkipsReconnectedKey(t *testing.T) {
	c := startReapCell(t, 1)
	a := c.nodes[0]
	tid := c.t1.ID.String()

	endClean(t, c.addr(0), "first")
	eventually(t, "the first key to go at once", func() bool { return keyGone(t, a, tid, "first") })

	endClean(t, c.addr(0), "back")
	eventually(t, "the key to wait in the queue", func() bool {
		a.cluster.reapMu.Lock()
		defer a.cluster.reapMu.Unlock()

		_, ok := a.cluster.reapPending[namespacedID(tid, "back")]

		return ok
	})

	_, _, err := connect5(t, c.addr(0), "back", "u1", true)
	require.NoError(t, err)

	rec, err := sessionKey(t, a, tid, "back")
	require.NoError(t, err)
	require.Equal(t, "n1", rec.Owner)

	a.cluster.reapMu.Lock()
	_, queued := a.cluster.reapPending[namespacedID(tid, "back")]
	a.cluster.reapMu.Unlock()

	require.False(t, queued, "the CONNECT took the key out of the queue")
	require.Equal(t, uint64(1), a.cluster.reaped.Load())
}

// A clean session whose record holds a will is deleted at once, past a
// queue that waits: a reclaim of a key left behind would publish the will.
func TestReaperBypassedForWill(t *testing.T) {
	c := startReapCell(t, 1)
	a := c.nodes[0]
	tid := c.t1.ID.String()

	endClean(t, c.addr(0), "q1")
	endClean(t, c.addr(0), "q2")

	cl, _, err := dial5(t, c.addr(0), &paho.Connect{
		ClientID: "willed", Username: "u1", UsernameFlag: true, Password: []byte("secret"), PasswordFlag: true,
		CleanStart: true, KeepAlive: 30,
		WillMessage: &paho.WillMessage{Topic: "w/willed", Payload: []byte("bye")},
	})
	require.NoError(t, err)
	require.NoError(t, cl.Disconnect(&paho.Disconnect{ReasonCode: 0}))

	eventuallyWithin(t, 3*time.Second, "the will's key to go", func() bool { return keyGone(t, a, tid, "willed") })
	require.False(t, keyGone(t, a, tid, "q2"), "q2 still waits in the queue")
}

// A key in the queue reads as a connection of its node; a kick from another
// node makes that node delete it on the spot, so the kick does not wait out
// the queue.
func TestKickReapsQueuedKey(t *testing.T) {
	c := startReapCell(t, 2)
	a, b := c.nodes[0], c.nodes[1]
	tid := c.t1.ID.String()

	endClean(t, c.addr(0), "k1")
	endClean(t, c.addr(0), "k2")

	rec, err := sessionKey(t, b, tid, "k2")
	require.NoError(t, err)
	require.Equal(t, "n1", rec.Owner, "k2 waits in n1's queue")

	start := time.Now()

	require.NoError(t, b.Kick(tid, "k2"))
	require.Less(t, time.Since(start), remoteAdminWait, "the kick did not wait out the queue")
	require.True(t, keyGone(t, b, tid, "k2"))
	require.Equal(t, uint64(1), a.cluster.kickEvents.Load())
}

// Stop deletes what the queue still holds, without pacing.
func TestReaperDrainsOnStop(t *testing.T) {
	c := startReapCell(t, 2)
	a, b := c.nodes[0], c.nodes[1]
	tid := c.t1.ID.String()

	ids := []string{"s1", "s2", "s3", "s4"}
	for _, id := range ids {
		endClean(t, c.addr(0), id)
	}

	require.False(t, keyGone(t, b, tid, "s4"), "s4 waits in the queue")

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	require.NoError(t, a.Stop(ctx))

	for _, id := range ids {
		require.True(t, keyGone(t, b, tid, id), "%s left behind at Stop", id)
	}
}
