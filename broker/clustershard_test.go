package broker

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/subject"
)

// bucketHolds reports whether the bucket of the cell holds a session record
// for clientID of tenantID.
func bucketHolds(t *testing.T, conn *cluster.Conn, bucket, tenantID, clientID string) bool {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	kv, err := conn.JS().KeyValue(ctx, bucket)
	require.NoError(t, err)

	_, err = kv.Get(ctx, subject.SessionKey(tenantID, clientID))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return false
	}

	require.NoError(t, err)

	return true
}

// shardHolds reports whether any of the cell's n shards holds clientID's
// session.
func shardHolds(t *testing.T, conn *cluster.Conn, cfg cluster.Config, n int, tenantID, clientID string) bool {
	t.Helper()

	for i := range n {
		if bucketHolds(t, conn, cfg.ShardBucket(n, i), tenantID, clientID) {
			return true
		}
	}

	return false
}

// A cell that runs on one sessions bucket shards it while it runs: a node
// configured for shards joins, writes the layout, and from then on a session
// moves to its shard when it is next acquired. An offline persistent session
// resumes on the new node with every message it missed, and a connected one
// taken over by another node keeps its subscription.
func TestSessionsMoveToShardsWhileRunning(t *testing.T) {
	if sessionShardsUnderTest(0) != 0 {
		t.Skip("the cell is sharded from the start")
	}

	const shards = 4

	c := startCluster(t, 2)
	tid := c.t1.ID.String()
	cfg := c.nodes[0].cluster.Config

	// "away" goes offline with a subscription; "stay" stays connected on n1.
	away, _, err := connect5(t, c.addr(0), "away", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, away, "sh/#", 1, false)
	require.NoError(t, away.Disconnect(&paho.Disconnect{ReasonCode: 0}))
	waitOffline(t, c.nodes[1], tid, "away")

	stay, _, err := connect5(t, c.addr(0), "stay", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, stay, "st/#", 1, false)

	// A SUBACK comes before the flusher writes the subscription: wait for
	// the write, or a takeover would resume the session without it.
	eventually(t, "stay's subscription in its record", func() bool {
		rec, kerr := sessionKey(t, c.nodes[1], tid, "stay")

		return kerr == nil && len(rec.Subscriptions) == 1
	})

	for _, id := range []string{"away", "stay"} {
		require.True(t, bucketHolds(t, c.conns[0], cfg.SessionsBucket(), tid, id), id)
	}

	pub, _, err := connect5(t, c.addr(1), "sh-pub", "u1", true)
	require.NoError(t, err)

	for i := range 10 {
		require.Equal(t, byte(0), publishQ(t, pub, "sh/x", strconv.Itoa(i), 1))
	}

	c.addNode(t, func(cc *cluster.Config) { cc.SessionShards = shards })

	eventually(t, "every node to settle on the layout", func() bool {
		for _, b := range c.nodes {
			if n, settled := b.cluster.Sessions.Shards(); n != shards || !settled {
				return false
			}
		}

		return layoutWritten(t, c.conns[0], cfg)
	})

	// The offline session resumes on the new node, from its shard.
	away2, ca, err := connect5(t, c.addr(2), "away", "u1", false)
	require.NoError(t, err)
	require.True(t, ca.SessionPresent, "the session did not survive the move")

	for i := range 10 {
		require.Equal(t, strconv.Itoa(i), recvLog(t, away2).Payload)
	}

	require.Equal(t, byte(0), publishQ(t, pub, "sh/x", "live", 1))
	require.Equal(t, "live", recvLog(t, away2).Payload)

	require.True(t, shardHolds(t, c.conns[0], cfg, shards, tid, "away"))
	require.False(t, bucketHolds(t, c.conns[0], cfg.SessionsBucket(), tid, "away"))

	// The connected one, taken over on n2: n1 lets it go, n2 serves it.
	stay2, ca, err := connect5(t, c.addr(1), "stay", "u1", false)
	require.NoError(t, err)
	require.True(t, ca.SessionPresent)

	select {
	case <-stay.disconnects:
	case <-time.After(waitTimeout):
		t.Fatal("n1 kept serving a session that moved to n2")
	}

	require.Equal(t, byte(0), publishQ(t, pub, "st/x", "after", 1))
	require.Equal(t, "after", recvLog(t, stay2).Payload)

	require.True(t, shardHolds(t, c.conns[0], cfg, shards, tid, "stay"))

	rec, err := sessionKey(t, c.nodes[0], tid, "stay")
	require.NoError(t, err)
	require.Equal(t, "n2", rec.Owner)
}

// layoutWritten reports whether the cell's sessions layout is written.
func layoutWritten(t *testing.T, conn *cluster.Conn, cfg cluster.Config) bool {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	kv, err := conn.JS().KeyValue(ctx, cfg.SessionsBucket())
	require.NoError(t, err)

	_, err = kv.Get(ctx, "layout")

	return err == nil
}
