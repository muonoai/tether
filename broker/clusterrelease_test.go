package broker

import (
	"context"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/cluster"
)

// In a cell, a release deletes the tenant's sessions from the cell's store
// (one owned by the other node included), its retained messages from the
// retained store, and its messages from the log; the other tenant keeps all
// of its own.
func TestClusterReleaseTenant(t *testing.T) {
	tn, other := placed("east"), placed("east")
	moved := moveTo(tn, "west")
	all := acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}

	// With a control bus, as a host wires it: the release tells every node
	// to let the tenant's clients go, and asks the owner of a session to
	// delete it.
	c := buildCell(t, nil, 2, testConfig(),
		map[string]*auth.Identity{"u1": ident(tn, "u1"), "u2": ident(other, "u2")},
		fakePerms{rules: map[string]acl.Rules{"u1": all, "u2": all}},
		func(b *Broker) { b.deps.Placement = &Placement{Cell: "east", DefaultCell: "east"} }, nil, true)
	a, b := c.nodes[0], c.nodes[1]
	ctx := t.Context()
	tid, oid := tn.ID.String(), other.ID.String()

	// An offline persistent session on each node, and one of the other
	// tenant.
	for i, node := range []*Broker{a, b} {
		cl, _, err := connect5(t, node.Addr().String(), []string{"s-a", "s-b"}[i], "u1", false)
		require.NoError(t, err)
		require.Equal(t, []byte{1}, subscribe5(t, cl, "cmd/#"))
		require.NoError(t, cl.Disconnect(&paho.Disconnect{ReasonCode: 0}))
	}

	o, _, err := connect5(t, a.Addr().String(), "o-1", "u2", false)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribe5(t, o, "cmd/#"))

	// Queued QoS 1 messages in the log for both tenants, and retained ones.
	p, _, err := connect5(t, a.Addr().String(), "pub", "u1", true)
	require.NoError(t, err)
	require.Equal(t, byte(0), publish5(t, p, "cmd/x", "queued"))
	require.NoError(t, a.Publish(ctx, tid, "state/a", []byte("1"), 1, true))
	require.NoError(t, a.Publish(ctx, oid, "state/o", []byte("o"), 1, true))

	q, _, err := connect5(t, a.Addr().String(), "opub", "u2", true)
	require.NoError(t, err)
	require.Equal(t, byte(0), publish5(t, q, "cmd/y", "kept"))

	require.Eventually(t, func() bool {
		entries, lerr := a.cluster.Sessions.Entries(ctx, tid)

		return lerr == nil && len(entries) >= 2
	}, waitTimeout, 20*time.Millisecond)

	countLog := func(tenantID string) int {
		n := 0
		require.NoError(t, a.cluster.Log.Replay(ctx, tenantID, 1, 1<<62, func(cluster.LogMessage) error {
			n++

			return nil
		}))

		return n
	}

	require.Positive(t, countLog(tid))

	theirLog := countLog(oid)
	require.Positive(t, theirLog)

	rctx, cancel := context.WithTimeout(ctx, 2*waitTimeout)
	defer cancel()

	rel, err := b.ReleaseTenant(rctx, moved)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, rel.Sessions, 2)
	assert.True(t, rel.LogPurged)
	require.Len(t, rel.Retained, 1)
	assert.Equal(t, "state/a", rel.Retained[0].Topic)

	entries, err := a.cluster.Sessions.Entries(ctx, tid)
	require.NoError(t, err)
	assert.Empty(t, entries, "no session of the tenant is left in the cell")

	msgs, err := a.cluster.Retained.Load(ctx, tid)
	require.NoError(t, err)
	assert.Empty(t, msgs)

	kept, err := a.cluster.Sessions.Entries(ctx, oid)
	require.NoError(t, err)
	assert.NotEmpty(t, kept, "the other tenant's sessions stay")

	theirs, err := a.cluster.Retained.Load(ctx, oid)
	require.NoError(t, err)
	assert.Len(t, theirs, 1)

	assert.Zero(t, countLog(tid), "the tenant's log was purged")
	assert.Equal(t, theirLog, countLog(oid), "the other tenant's log is whole")

	requireConnected(t, o)
}
