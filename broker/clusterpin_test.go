package broker

import (
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/internal/chaos"
)

// pinCellReaderIdle is how long an idle log reader lives in the pinning
// tests' cells, so a reader left behind by a move goes quickly.
const pinCellReaderIdle = 200 * time.Millisecond

// startPinCell starts a live cell of three nodes, n1 and n2 pinned to the
// tenant t1 and n3 pinned to nobody, with load reports on, every node
// listening on an address it advertises when advertise is set, and nodes 0 to
// proxied-1 behind fault proxies. Moves are looked for every 50 ms.
func startPinCell(t *testing.T, proxied int, advertise bool) *liveCell {
	t.Helper()

	return startPinCellPaced(t, proxied, advertise, 50*time.Millisecond, pinMovesPerTick)
}

// startPinCellPaced is startPinCell with moves looked for every every, at
// most moves of them a look.
func startPinCellPaced(t *testing.T, proxied int, advertise bool, every time.Duration, moves int) *liveCell {
	t.Helper()

	setPinTimings(t, every, moves)

	return startLiveCellTweaked(t, 3, proxied,
		func(c *liveCell, i int, cfg *Config, ccfg *cluster.Config) {
			cfg.TCPAddress = freeAddr(t)

			if advertise {
				ccfg.Advertise = cfg.TCPAddress
			}

			if i < 2 {
				ccfg.PinnedTenants = []string{c.t1.ID.String()}
			}
		},
		func(b *Broker) {
			b.cluster.metrics = &pinMetrics{}
			b.cluster.Load = cluster.NewLoad(b.cluster.Conn, b.cluster.Config)
			b.cluster.readerIdle = pinCellReaderIdle
			b.cluster.readerSweep = 50 * time.Millisecond
		})
}

// pinMetrics is a ClusterMetrics that counts the pin reports alone.
type pinMetrics struct {
	noClusterMetrics

	redirects, strays, moves atomic.Uint64
}

func (m *pinMetrics) PinRedirect() { m.redirects.Add(1) }
func (m *pinMetrics) PinStray()    { m.strays.Add(1) }
func (m *pinMetrics) PinMove()     { m.moves.Add(1) }

// requirePinMetrics checks that every node of a pin cell reported each
// redirect, stray and move it counted to its metrics.
func requirePinMetrics(t *testing.T, c *liveCell) {
	t.Helper()

	for i, b := range c.nodes {
		m, ok := b.cluster.metrics.(*pinMetrics)
		require.True(t, ok, "node %d has no pin metrics", i)
		require.Equal(t, b.cluster.pinRedirects.Load(), m.redirects.Load(), "node %d's redirects", i)
		require.Equal(t, b.cluster.pinStrays.Load(), m.strays.Load(), "node %d's strays", i)
		require.Equal(t, b.cluster.pinMoves.Load(), m.moves.Load(), "node %d's moves", i)
	}
}

// setPinTimings sets pinInterval and pinMovesPerTick until the test ends.
func setPinTimings(t *testing.T, every time.Duration, moves int) {
	t.Helper()

	oldEvery, oldMoves := pinInterval, pinMovesPerTick
	pinInterval, pinMovesPerTick = every, moves

	t.Cleanup(func() { pinInterval, pinMovesPerTick = oldEvery, oldMoves })
}

// homeIDs is the IDs of the nodes node b places tenantID's clients on.
func homeIDs(b *Broker, tenantID string) []string {
	home := cluster.Home(b.upNodes(), tenantID)
	out := make([]string, 0, len(home))

	for _, n := range home {
		out = append(out, n.ID)
	}

	return out
}

// requireRedirect connects a 5.0 client of user with clientID to addr and
// requires the CONNACK to be 0x9C (use another server). It returns the
// Server Reference.
func requireRedirect(t *testing.T, addr, clientID, user string) string {
	t.Helper()

	_, ca, err := connect5(t, addr, clientID, user, true)
	require.Error(t, err)
	require.NotNil(t, ca)
	require.Equal(t, packets.ErrUseAnotherServer.Code, ca.ReasonCode)
	require.NotNil(t, ca.Properties)

	return ca.Properties.ServerReference
}

// A pinned tenant's clients are served on its nodes and its log is read only
// there; a client that lands elsewhere is sent there, and the other tenants'
// clients are sent off its nodes. QoS 1 still flows between the set's nodes.
func TestPinnedTenantStaysOnItsNodes(t *testing.T) {
	c := startPinCell(t, 0, true)
	n1, n2, n3 := c.nodes[0], c.nodes[1], c.nodes[2]
	t1, t2 := c.t1.ID.String(), c.t2.ID.String()

	eventually(t, "every node sees the pins and the load reports", func() bool {
		for _, b := range c.nodes {
			if !slices.Equal(homeIDs(b, t1), []string{"n1", "n2"}) || !slices.Equal(homeIDs(b, t2), []string{"n3"}) {
				return false
			}
		}

		return true
	})

	// Every node lists each node's pins and address with its usage.
	for _, b := range c.nodes {
		rows := b.Nodes()
		require.Len(t, rows, 3)

		for i, row := range rows {
			require.Equal(t, fmt.Sprintf("n%d", i+1), row.NodeID)
			require.Equal(t, c.addr(i), row.Advertise, "%s's address", row.NodeID)

			if i < 2 {
				require.Equal(t, []string{t1}, row.PinnedTenants, "%s's pins", row.NodeID)
			} else {
				require.Empty(t, row.PinnedTenants, "n3 is pinned to nobody")
			}
		}
	}

	// t1 on n3 goes to its set; following the reference connects.
	ref := requireRedirect(t, c.addr(2), "a3", "u1")
	require.Contains(t, []string{c.addr(0), c.addr(1)}, ref)
	require.Equal(t, ref, requireRedirect(t, c.addr(2), "a3", "u1"), "one client goes to one node")

	a3, _, err := connect5(t, ref, "a3", "u1", true)
	require.NoError(t, err)

	a1, _, err := connect5(t, c.addr(0), "a1", "u1", true)
	require.NoError(t, err)

	a2, _, err := connect5(t, c.addr(1), "a2", "u1", true)
	require.NoError(t, err)

	// t2 on n1 goes to n3, the one node pinned to nobody.
	require.Equal(t, c.addr(2), requireRedirect(t, c.addr(0), "b1", "u2"))

	b1, _, err := connect5(t, c.addr(2), "b1", "u2", true)
	require.NoError(t, err)

	require.Equal(t, []string{t1}, n1.cluster.readerTenants())
	require.Equal(t, []string{t1}, n2.cluster.readerTenants())
	require.Equal(t, []string{t2}, n3.cluster.readerTenants())

	// QoS 1 across the set, and within n3 for t2.
	subscribeQoS(t, a2, "x/#", 1, false)
	subscribeQoS(t, a3, "x/#", 1, false)
	require.Zero(t, publish5(t, a1, "x/1", "hi"))
	require.Equal(t, "x/1", recvMsg(t, a2).Topic)
	require.Equal(t, "x/1", recvMsg(t, a3).Topic)

	subscribeQoS(t, b1, "y/#", 1, false)
	require.Zero(t, publish5(t, b1, "y/1", "hi"))
	require.Equal(t, "y/1", recvMsg(t, b1).Topic)

	require.Equal(t, uint64(1), n1.cluster.pinRedirects.Load())
	require.Equal(t, uint64(2), n3.cluster.pinRedirects.Load())

	// Nothing here belongs elsewhere, so nothing moves.
	time.Sleep(5 * pinInterval)

	for _, b := range c.nodes {
		require.Zero(t, b.cluster.pinMoves.Load())
		require.Zero(t, b.cluster.pinStrays.Load())
	}

	require.Equal(t, []string{t1}, n1.cluster.readerTenants())
	require.Equal(t, []string{t1}, n2.cluster.readerTenants())
	require.Equal(t, []string{t2}, n3.cluster.readerTenants())
	requirePinMetrics(t, c)
}

// A 3.1.1 client has no redirect, so one that lands where its tenant is not
// placed is served there, at the cost of a reader of its tenant's log on that
// node while it stays.
func TestPinnedStray311Served(t *testing.T) {
	c := startPinCell(t, 0, true)
	n3 := c.nodes[2]
	t1 := c.t1.ID.String()

	eventually(t, "n3 sees the pins", func() bool { return slices.Equal(homeIDs(n3, t1), []string{"n1", "n2"}) })

	conn, code := rawConnect311(t, c.addr(2), "s1")
	require.Zero(t, code)
	require.Equal(t, uint64(1), n3.cluster.pinStrays.Load())
	require.Contains(t, n3.cluster.readerTenants(), t1)

	// It is not moved: a 3.1.1 client cannot be told where to go.
	time.Sleep(5 * pinInterval)
	require.Zero(t, n3.cluster.pinMoves.Load())
	requirePinMetrics(t, c)

	_ = conn.Close()

	eventually(t, "n3's reader of t1 stops once the stray left", func() bool {
		return !slices.Contains(n3.cluster.readerTenants(), t1)
	})
}

// With no node advertising an address there is nowhere to send a client, so
// a 5.0 client is served where it landed too.
func TestPinnedNoAdvertiseServes(t *testing.T) {
	c := startPinCell(t, 0, false)
	n3 := c.nodes[2]
	t1 := c.t1.ID.String()

	eventually(t, "n3 sees the pins", func() bool { return slices.Equal(homeIDs(n3, t1), []string{"n1", "n2"}) })

	_, _, err := connect5(t, c.addr(2), "a3", "u1", true)
	require.NoError(t, err)
	require.Equal(t, uint64(1), n3.cluster.pinStrays.Load())
	require.Zero(t, n3.cluster.pinRedirects.Load())

	time.Sleep(5 * pinInterval)
	require.Zero(t, n3.cluster.pinMoves.Load())
}

// A node of the set that fails hands the tenant to the rest of the set; with
// the whole set down the tenant is served by the whole cell; and once a set
// node is back, its tenant's clients move back to it and the reader left on
// the open node stops.
func TestPinnedSetFailover(t *testing.T) {
	c := startPinCell(t, 2, true)
	n2, n3 := c.nodes[1], c.nodes[2]
	t1 := c.t1.ID.String()

	eventually(t, "every node sees the pins", func() bool {
		for _, b := range c.nodes {
			if !slices.Equal(homeIDs(b, t1), []string{"n1", "n2"}) {
				return false
			}
		}

		return true
	})

	a1, _, err := connect5(t, c.addr(0), "a1", "u1", true)
	require.NoError(t, err)

	// n1 fails: it fences and drops a1, and the rest of the cell takes it
	// out of t1's set.
	c.proxies[0].SetMode(chaos.Both, chaos.Blackhole)

	select {
	case <-a1.Done():
	case <-time.After(liveWait):
		t.Fatal("n1 kept its client after it was cut off")
	}

	eventuallyLive(t, "n2 and n3 take n1 out of t1's set", func() bool {
		return slices.Equal(homeIDs(n2, t1), []string{"n2"}) && slices.Equal(homeIDs(n3, t1), []string{"n2"})
	})

	// a1 comes back through n3 and is sent to n2, the rest of its set.
	require.Equal(t, c.addr(1), requireRedirect(t, c.addr(2), "a1", "u1"))

	a1, _, err = connect5(t, c.addr(1), "a1", "u1", true)
	require.NoError(t, err)
	require.Equal(t, []string{t1}, n2.cluster.readerTenants())
	require.NotContains(t, n3.cluster.readerTenants(), t1)

	// n2 fails too: t1's set is empty, and the whole cell serves it.
	c.proxies[1].SetMode(chaos.Both, chaos.Blackhole)

	select {
	case <-a1.Done():
	case <-time.After(liveWait):
		t.Fatal("n2 kept its client after it was cut off")
	}

	eventuallyLive(t, "n3 serves t1 itself", func() bool { return slices.Equal(homeIDs(n3, t1), []string{"n3"}) })

	a1, _, err = connect5(t, c.addr(2), "a1", "u1", true)
	require.NoError(t, err)
	require.Contains(t, n3.cluster.readerTenants(), t1)

	subscribeQoS(t, a1, "x/#", 1, false)
	require.Zero(t, publish5(t, a1, "x/1", "hi"))
	require.Equal(t, "x/1", recvMsg(t, a1).Topic)

	// n1 comes back: n3 moves a1 to it, and n3's reader of t1 goes idle.
	c.proxies[0].SetMode(chaos.Both, chaos.Pass)

	var d *paho.Disconnect

	select {
	case d = <-a1.disconnects:
	case <-time.After(liveWait):
		t.Fatal("a1 was not moved back to n1")
	}

	require.Equal(t, packets.ErrUseAnotherServer.Code, d.ReasonCode)
	require.NotNil(t, d.Properties)
	require.Equal(t, c.addr(0), d.Properties.ServerReference)
	require.Equal(t, uint64(1), n3.cluster.pinMoves.Load())

	a1, _, err = connect5(t, c.addr(0), "a1", "u1", true)
	require.NoError(t, err)

	eventuallyLive(t, "n3's reader of t1 stops", func() bool {
		return !slices.Contains(n3.cluster.readerTenants(), t1)
	})

	require.Equal(t, []string{t1}, c.nodes[0].cluster.readerTenants())
	_ = a1
}

// A move is a trickle: one look moves at most pinMovesPerTick clients.
func TestPinnedMovesPaced(t *testing.T) {
	// One move a look, and a look every 300 ms.
	c := startPinCellPaced(t, 2, true, 300*time.Millisecond, 1)
	n3 := c.nodes[2]
	t1 := c.t1.ID.String()

	eventually(t, "n3 sees the pins", func() bool { return slices.Equal(homeIDs(n3, t1), []string{"n1", "n2"}) })

	// The whole set down: t1's clients land on n3.
	c.proxies[0].SetMode(chaos.Both, chaos.Blackhole)
	c.proxies[1].SetMode(chaos.Both, chaos.Blackhole)

	eventuallyLive(t, "n3 serves t1 itself", func() bool { return slices.Equal(homeIDs(n3, t1), []string{"n3"}) })

	clients := make([]*client5, 0, 3)

	for _, id := range []string{"m1", "m2", "m3"} {
		cl, _, err := connect5(t, c.addr(2), id, "u1", true)
		require.NoError(t, err)

		clients = append(clients, cl)
	}

	c.proxies[0].SetMode(chaos.Both, chaos.Pass)

	eventuallyLive(t, "the first move", func() bool { return n3.cluster.pinMoves.Load() >= 1 })

	first := time.Now()

	eventuallyLive(t, "every client moved", func() bool { return n3.cluster.pinMoves.Load() == 3 })
	require.GreaterOrEqual(t, time.Since(first), 400*time.Millisecond, "three moves take at least two more looks")
	requirePinMetrics(t, c)

	for _, cl := range clients {
		select {
		case d := <-cl.disconnects:
			require.Equal(t, packets.ErrUseAnotherServer.Code, d.ReasonCode)
			require.Equal(t, c.addr(0), d.Properties.ServerReference)
		case <-time.After(liveWait):
			t.Fatal("a client was not moved")
		}
	}
}
