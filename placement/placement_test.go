package placement_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
)

func TestConfigValidate(t *testing.T) {
	assert.NoError(t, placement.Config{}.Validate(""), "off checks nothing")

	ok := placement.Config{Enabled: true, DefaultCell: "east"}
	require.NoError(t, ok.Validate("west"))
	assert.Equal(t, "west", ok.NodeCell("west"))
	assert.Equal(t, placement.DefaultSweepInterval, ok.Interval())

	ok.Cell = "west"
	require.NoError(t, ok.Validate(""))
	require.NoError(t, ok.Validate("west"))
	require.Error(t, ok.Validate("north"), "the two names of the node's cell disagree")

	for _, bad := range []placement.Config{
		{Enabled: true, DefaultCell: "east"},
		{Enabled: true, Cell: "West", DefaultCell: "east"},
		{Enabled: true, Cell: "west"},
		{Enabled: true, Cell: "west", DefaultCell: "east", SweepInterval: -time.Second},
	} {
		assert.Error(t, bad.Validate(""), "%+v", bad)
	}

	assert.Equal(t, time.Second, placement.Config{SweepInterval: time.Second}.Interval())
}

// countingCells counts GetCell calls.
type countingCells struct {
	*memory.Store

	mu    sync.Mutex
	calls int
}

func (c *countingCells) GetCell(ctx context.Context, name string) (*cell.Cell, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()

	return c.Store.GetCell(ctx, name)
}

func TestDirectoryCachesFoundCellsOnly(t *testing.T) {
	st := &countingCells{Store: memory.New()}
	d := placement.NewDirectory(st)
	ctx := t.Context()

	_, err := d.Cell(ctx, "east")
	require.ErrorIs(t, err, tether.ErrNotFound)

	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "east", ServerReference: "e:1"}))

	got, err := d.Cell(ctx, "east")
	require.NoError(t, err, "a miss is not cached")
	assert.Equal(t, "e:1", got.ServerReference)

	got.ServerReference = "changed by the caller"

	again, err := d.Cell(ctx, "east")
	require.NoError(t, err)
	assert.Equal(t, "e:1", again.ServerReference, "the caller gets a copy")
	assert.Equal(t, 2, st.calls, "the second hit came from memory")

	d.Evict("east")

	_, err = d.Cell(ctx, "east")
	require.NoError(t, err)
	assert.Equal(t, 3, st.calls)
}

// fakeNode is a broker with a fixed set of live tenants that records the
// snapshots EnforcePlacement got, and disconnects the ones placed outside
// its cell.
type fakeNode struct {
	cell, defaultCell string
	live              []string

	mu       sync.Mutex
	enforced map[string]string
}

func (n *fakeNode) LiveTenants() []string { return n.live }

func (n *fakeNode) EnforcePlacement(_ context.Context, t *tenant.Tenant) int {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.enforced == nil {
		n.enforced = make(map[string]string)
	}

	n.enforced[t.ID.String()] = t.Cell

	home := t.Cell
	if home == "" {
		home = n.defaultCell
	}

	if home != n.cell {
		return 1
	}

	return 0
}

func (n *fakeNode) seen() map[string]string {
	n.mu.Lock()
	defer n.mu.Unlock()

	out := make(map[string]string, len(n.enforced))
	for k, v := range n.enforced {
		out[k] = v
	}

	return out
}

func mustTenant(t *testing.T, st *memory.Store, ext, cellName string) *tenant.Tenant {
	t.Helper()

	tn := &tenant.Tenant{ID: id.NewTenantID(), AppID: "app", ExternalID: ext, Enabled: true, Cell: cellName}
	require.NoError(t, st.CreateTenant(t.Context(), tn))

	return tn
}

// A sweep leaves the node's own tenants alone without reading them, reads
// the rest, and hands the moved ones to the node.
func TestSweepFindsMovedTenants(t *testing.T) {
	st := memory.New()
	home := mustTenant(t, st, "home", "west")
	moved := mustTenant(t, st, "moved", "east")
	unplaced := mustTenant(t, st, "unplaced", "")
	gone := id.NewTenantID()

	node := &fakeNode{cell: "west", defaultCell: "east",
		live: []string{home.ID.String(), moved.ID.String(), unplaced.ID.String(), gone.String(), "not-an-id"}}

	var heard []id.TenantID

	s := placement.NewSweeper(node, st, "west", time.Hour, placement.WithOnMoved(func(tid id.TenantID) { heard = append(heard, tid) }))

	n, err := s.Sweep(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, n, "the moved tenant and the unplaced one (its home is east)")

	seen := node.seen()
	assert.NotContains(t, seen, home.ID.String(), "a tenant placed here is not read again")
	assert.Equal(t, "east", seen[moved.ID.String()])
	assert.Contains(t, seen, unplaced.ID.String())
	assert.NotContains(t, seen, gone.String(), "a deleted tenant is not the sweep's")
	assert.Equal(t, []id.TenantID{moved.ID}, heard, "only a tenant placed in another cell counts as moved")
}

// failingList fails ListTenants.
type failingList struct{ *memory.Store }

func (failingList) ListTenants(context.Context, tenant.ListFilter) ([]*tenant.Tenant, error) {
	return nil, errors.New("store down")
}

// A store outage disconnects nobody.
func TestSweepWithTheStoreDownDisconnectsNobody(t *testing.T) {
	st := memory.New()
	moved := mustTenant(t, st, "moved", "east")
	node := &fakeNode{cell: "west", defaultCell: "east", live: []string{moved.ID.String()}}

	n, err := placement.NewSweeper(node, failingList{st}, "west", 0).Sweep(t.Context())
	require.Error(t, err)
	assert.Zero(t, n)
	assert.Empty(t, node.seen())
}

// The list is read a page at a time: more tenants than one page are all
// recognised as home.
func TestSweepPagesThroughTheCell(t *testing.T) {
	st := memory.New()
	node := &fakeNode{cell: "west", defaultCell: "east"}

	for i := range 1100 {
		tn := mustTenant(t, st, "t"+string(rune('a'+i%26))+id.NewTenantID().String(), "west")
		node.live = append(node.live, tn.ID.String())
	}

	n, err := placement.NewSweeper(node, st, "west", 0).Sweep(t.Context())
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Empty(t, node.seen(), "every live tenant was on the cell's list")
}

// Start sweeps on its own until Stop.
func TestSweeperRuns(t *testing.T) {
	st := memory.New()
	moved := mustTenant(t, st, "moved", "east")
	node := &fakeNode{cell: "west", defaultCell: "east", live: []string{moved.ID.String()}}

	s := placement.NewSweeper(node, st, "west", 10*time.Millisecond)
	s.Start()

	require.Eventually(t, func() bool { return len(node.seen()) == 1 }, 5*time.Second, 10*time.Millisecond)

	s.Stop()
	s.Stop()
}
