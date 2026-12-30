package broker

import (
	"log/slog"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	mqtt "github.com/muonoai/tether/internal/mochi"

	"github.com/muonoai/tether/cluster"
)

// Large-tenant pinning (cluster.Config.PinnedTenants, cluster/pin.go).
//
// The load balancer is meant to send a pinned tenant's clients to its nodes
// and everyone else's to the nodes pinned to nobody, by hostname, the way the
// cell itself is chosen. The broker covers what the load balancer gets wrong,
// a set that changed, and a node that died and came back:
//
//   - A 5.0 client that CONNECTs to a node where its tenant does not belong
//     is refused with CONNACK 0x9C (use another server) and the Server
//     Reference of a node where it does (cluster.Pick), before anything is
//     loaded for it: no entitlement call, no slot, no log reader, no session
//     key.
//   - A 3.1.1 client, which has no redirect, is served where it landed, and
//     so is any client when no node where it belongs advertises an address.
//     Refusing it would only take its tenant offline; serving it costs this
//     node one reader of the tenant's log while it stays.
//   - Every pinInterval the node looks for 5.0 connections that no longer
//     belong on it (a pin added, a set node back from the dead) and moves at
//     most pinMovesPerTick of them with DISCONNECT 0x9C and the Server
//     Reference, so a large move is a trickle and not a reconnect storm.
//
// Nothing here runs without Cluster.Members, which says who is alive, or while
// no live node is pinned to anything.

// pinInterval is how often the node looks for connections to move, and
// pinMovesPerTick caps the moves of one look. Tests may change both before
// Start.
var (
	pinInterval     = time.Second
	pinMovesPerTick = 100
)

// upNodes is the cell's live nodes for placement: Members.Nodes, less the
// peers whose load report is gone when the node watches load reports. A peer
// that stops withdraws its report (withdrawLoad) and one that dies stops
// renewing it, so that drops it within three LoadIntervals rather than the
// Lease and 2 s Members takes, and no client is sent to a node that left. Nil
// without Members, or while fenced.
func (b *Broker) upNodes() []cluster.Node {
	n := b.cluster
	if n == nil || n.Members == nil {
		return nil
	}

	nodes := n.Members.Nodes()
	if !b.reportsLoad() || !cluster.AnyReserved(nodes) {
		return nodes
	}

	now := time.Now()
	up := nodes[:0:0]

	b.load.mu.Lock()

	for _, nd := range nodes {
		if nd.Self {
			up = append(up, nd)

			continue
		}

		if p := b.load.peers[nd.ID]; p != nil && b.load.live(p, now) {
			up = append(up, nd)
		}
	}

	b.load.mu.Unlock()

	return up
}

// placement decides where a client of tenantID with client ID rawID belongs,
// given the live nodes: here is true when this node is one of its homes; when
// it is not, ref is the Server Reference of the home to send it to, "" when
// no home but this node advertises an address.
func (b *Broker) placement(nodes []cluster.Node, tenantID, rawID string) (here bool, ref string) {
	self := b.selfNodeID()
	home := cluster.Home(nodes, tenantID)

	for _, nd := range home {
		if nd.ID == self {
			return true, ""
		}
	}

	to, ok := cluster.Pick(home, self, rawID)
	if !ok {
		return false, ""
	}

	return false, to.Addr
}

// placeConnect is OnConnectAuthenticate's placement check, after the client
// authenticated as tenantID. It returns the Server Reference to refuse a 5.0
// client with, or "" to serve it here: its tenant belongs here, the cell pins
// nothing, it is a 3.1.1 client, or no home of its tenant advertises an
// address. A client served where it does not belong is counted (pinStrays).
func (b *Broker) placeConnect(cl *mqtt.Client, tenantID string, log *slog.Logger) string {
	nodes := b.upNodes()
	if !cluster.AnyReserved(nodes) {
		return ""
	}

	here, ref := b.placement(nodes, tenantID, cl.ID)
	if here {
		return ""
	}

	if ref != "" && cl.Properties.ProtocolVersion == 5 {
		return ref
	}

	b.cluster.pinStrays.Add(1)
	b.cluster.metrics.PinStray()
	log.Debug("tether: serving a client on a node its tenant is not placed on",
		slog.Int("protocol", int(cl.Properties.ProtocolVersion)), slog.Bool("home_advertised", ref != ""))

	return ""
}

// redirectToNode refuses a CONNECT with 0x9C (use another server) and ref as the
// Server Reference. It is placement, not a failed login: it is neither
// audited nor counted as an auth failure.
func (h *hook) redirectToNode(cl *mqtt.Client, log *slog.Logger, ref string) bool {
	h.b.state.refuseTo(cl, packets.ErrUseAnotherServer, ref)
	h.b.cluster.pinRedirects.Add(1)
	h.b.cluster.metrics.PinRedirect()
	log.Debug("tether: client redirected to the node its tenant is placed on", slog.String("server_reference", ref))

	return false
}

// pinLoop moves the node's connections that belong elsewhere, every
// pinInterval until the node stops. It runs under goLive, from Start, only
// with Members.
func (b *Broker) pinLoop() {
	n := b.cluster

	every := pinInterval
	if every <= 0 {
		every = time.Second
	}

	tick := time.NewTicker(every)
	defer tick.Stop()

	for {
		select {
		case <-n.ctx.Done():
			return
		case <-tick.C:
		}

		b.movePinned()
	}
}

// movePinned moves at most pinMovesPerTick of this node's 5.0 connections
// whose tenant does not belong here to a node where it does, each with a
// DISCONNECT 0x9C naming that node. A connection whose tenant has no home with
// an address, and every 3.1.1 connection, stays. It does nothing while the
// node is fenced or stopping, or while no live node is pinned to anything.
func (b *Broker) movePinned() {
	n := b.cluster

	srv := n.server()
	if srv == nil || n.fenced.Load() {
		return
	}

	nodes := b.upNodes()
	if !cluster.AnyReserved(nodes) {
		return
	}

	// Whether each tenant belongs here, worked out once per look.
	home := make(map[string]bool)
	budget := pinMovesPerTick

	type move struct {
		st  *clientState
		ref string
	}

	var moves []move

	for _, st := range b.state.match(func(st *clientState) bool {
		return !st.cl.Net.Inline && st.cl.Properties.ProtocolVersion == 5 && st.serverRef.Load() == nil
	}) {
		if len(moves) >= budget {
			break
		}

		here, seen := home[st.tenantID]
		if !seen {
			here = cluster.IsHome(nodes, st.tenantID, b.selfNodeID())
			home[st.tenantID] = here
		}

		if here || st.cl.Closed() {
			continue
		}

		_, ref := b.placement(nodes, st.tenantID, st.rawID)
		if ref == "" {
			continue
		}

		if st.serverRef.CompareAndSwap(nil, &ref) {
			moves = append(moves, move{st: st, ref: ref})
		}
	}

	for _, m := range moves {
		n.pinMoves.Add(1)
		n.metrics.PinMove()

		st := m.st
		if !n.goLive(func() { disconnect(srv, b.log, st.cl, st.nsID(), packets.ErrUseAnotherServer) }) {
			return
		}
	}

	if len(moves) > 0 {
		b.log.Info("tether: moving clients to the nodes their tenants are placed on", slog.Int("clients", len(moves)))
	}
}
