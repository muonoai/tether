package cluster

import (
	"hash/fnv"
	"slices"
)

// Large-tenant pinning inside one cell.
//
// Every node of a cell reads the QoS 1 and 2 log of each tenant it has
// clients of, so a large tenant spread over every node costs a full read of
// its log per node. Pinning gives the tenant a set of nodes of its own: the
// nodes whose Config.PinnedTenants lists it. Its clients belong there, so its
// log is read there and nowhere else, each read still the single-filter
// consumer on "d.<tenant>.>". A node that lists any tenant is reserved: the
// clients of the tenants it does not list belong on the nodes that list none.
//
// The set is what the live nodes announce in their heartbeats, so a node that
// dies leaves its sets with nothing else to do, and a set with no live node
// left falls back to the whole cell. Each node decides its own membership
// from its own Config, so two nodes never disagree about where a client
// belongs while they agree on who is alive.

// Node is one live node of the cell, as Members.Nodes reports it.
type Node struct {
	// ID is the node's Config.NodeID.
	ID string
	// Addr is the node's Config.Advertise: where a client reaches it past
	// the load balancer. Empty when it advertises none.
	Addr string
	// Tenants is the node's Config.PinnedTenants. Do not change it.
	Tenants []string
	// Self is true for the node that reports it.
	Self bool
}

// Pins reports whether the node is pinned to tenantID.
func (n Node) Pins(tenantID string) bool { return slices.Contains(n.Tenants, tenantID) }

// Reserved reports whether the node is pinned to any tenant.
func (n Node) Reserved() bool { return len(n.Tenants) > 0 }

// AnyReserved reports whether any of nodes is reserved. When none is, every
// node is home to every tenant and placement has nothing to decide.
func AnyReserved(nodes []Node) bool {
	return slices.ContainsFunc(nodes, Node.Reserved)
}

// Home returns the nodes among nodes (the live ones) where tenantID's clients
// belong, in the order given:
//
//   - the nodes pinned to it, when any is live;
//   - otherwise the nodes pinned to no tenant, when any is live;
//   - otherwise all of nodes.
//
// So a pinned tenant whose whole set is down is served by the whole cell, and
// a cell whose every node is reserved still serves the other tenants.
func Home(nodes []Node, tenantID string) []Node {
	var pinned, open []Node

	for _, n := range nodes {
		switch {
		case n.Pins(tenantID):
			pinned = append(pinned, n)
		case !n.Reserved():
			open = append(open, n)
		}
	}

	switch {
	case len(pinned) > 0:
		return pinned
	case len(open) > 0:
		return open
	default:
		return nodes
	}
}

// IsHome reports whether the node selfID is among Home(nodes, tenantID).
func IsHome(nodes []Node, tenantID, selfID string) bool {
	return slices.ContainsFunc(Home(nodes, tenantID), func(n Node) bool { return n.ID == selfID })
}

// Pick chooses the node of home to send clientID to: one with an address,
// other than the node selfID, by rendezvous hashing of the client ID over the
// node IDs. So one client always goes to the same node while the set stays
// the same, the clients spread evenly over the set, and a node joining or
// leaving moves only the clients that hash to it. False when no node of home
// but selfID has an address.
func Pick(home []Node, selfID, clientID string) (Node, bool) {
	var (
		best  Node
		score uint64
		found bool
	)

	for _, n := range home {
		if n.Addr == "" || n.ID == selfID {
			continue
		}

		h := fnv.New64a()
		_, _ = h.Write([]byte(n.ID))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(clientID))

		if s := mix64(h.Sum64()); !found || s > score || (s == score && n.ID < best.ID) {
			best, score, found = n, s, true
		}
	}

	return best, found
}

// mix64 is splitmix64's finalizer. FNV-1a alone mixes its last bytes poorly,
// and the node IDs of a cell differ in about one byte, so without it one node
// would win the rendezvous for far more than its share of clients.
func mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31

	return x
}
