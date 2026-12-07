package storetest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/store"
	"github.com/muonoai/tether/tenant"
)

// uniqueCell returns a cell name no other subtest or earlier run will reuse:
// "c" and the last 15 characters of a fresh TypeID suffix, which are
// lowercase letters and digits.
func uniqueCell() string {
	s := id.NewTenantID().String()

	return "c" + s[len(s)-15:]
}

// uniqueHost returns a hostname no other subtest or earlier run will reuse.
func uniqueHost() string {
	s := id.NewTenantID().String()

	return "t" + s[strings.IndexByte(s, '_')+1:] + ".mqtt.example.com"
}

func newCell() *cell.Cell {
	return &cell.Cell{
		Name:            uniqueCell(),
		ServerReference: "cell.mqtt.example.com:8883",
		Address:         "10.0.0.1:8883",
	}
}

// A tenant's cell and hostname round-trip through Create, Get, the hostname
// lookup and Update.
func testTenantPlacement(t *testing.T, s store.Store) {
	ctx := context.Background()

	tn := newTenant()
	tn.Cell = uniqueCell()
	tn.Hostname = uniqueHost()
	mustCreateTenant(t, s, tn)

	got, err := s.GetTenant(ctx, tn.ID)
	require.NoError(t, err)
	assertTenantEqual(t, tn, got)

	got, err = s.GetTenantByHostname(ctx, tn.Hostname)
	require.NoError(t, err)
	assertTenantEqual(t, tn, got)

	// Moving the tenant to another cell and hostname frees the old name.
	oldHost := tn.Hostname
	tn.Cell = uniqueCell()
	tn.Hostname = uniqueHost()
	require.NoError(t, s.UpdateTenant(ctx, tn))

	got, err = s.GetTenant(ctx, tn.ID)
	require.NoError(t, err)
	assertTenantEqual(t, tn, got)

	_, err = s.GetTenantByHostname(ctx, oldHost)
	require.ErrorIs(t, err, tether.ErrNotFound)

	got, err = s.GetTenantByHostname(ctx, tn.Hostname)
	require.NoError(t, err)
	assert.Equal(t, tn.ID, got.ID)

	// Clearing both leaves a tenant with no cell and no hostname.
	host := tn.Hostname
	tn.Cell, tn.Hostname = "", ""
	require.NoError(t, s.UpdateTenant(ctx, tn))

	got, err = s.GetTenant(ctx, tn.ID)
	require.NoError(t, err)
	assert.Empty(t, got.Cell)
	assert.Empty(t, got.Hostname)

	_, err = s.GetTenantByHostname(ctx, host)
	require.ErrorIs(t, err, tether.ErrNotFound)

	// An empty hostname is never a lookup key, though tenants with none
	// exist.
	_, err = s.GetTenantByHostname(ctx, "")
	require.ErrorIs(t, err, tether.ErrNotFound)

	// Delete frees the hostname too.
	gone := newTenant()
	gone.Hostname = uniqueHost()
	mustCreateTenant(t, s, gone)
	require.NoError(t, s.DeleteTenant(ctx, gone.ID))

	_, err = s.GetTenantByHostname(ctx, gone.Hostname)
	require.ErrorIs(t, err, tether.ErrNotFound)

	again := newTenant()
	again.Hostname = gone.Hostname
	mustCreateTenant(t, s, again)
}

// A hostname belongs to one tenant at a time; any number of tenants have
// none.
func testTenantHostnameUnique(t *testing.T, s store.Store) {
	ctx := context.Background()

	a := newTenant()
	a.Hostname = uniqueHost()
	mustCreateTenant(t, s, a)

	dup := newTenant()
	dup.Hostname = a.Hostname
	require.ErrorIs(t, s.CreateTenant(ctx, dup), tether.ErrConflict)

	b := mustCreateTenant(t, s, newTenant())
	b.Hostname = a.Hostname
	require.ErrorIs(t, s.UpdateTenant(ctx, b), tether.ErrConflict)

	got, err := s.GetTenantByHostname(ctx, a.Hostname)
	require.NoError(t, err)
	assert.Equal(t, a.ID, got.ID, "a refused write must not take the hostname")

	// Rewriting a tenant with its own hostname is not a conflict.
	a.Name = "renamed"
	require.NoError(t, s.UpdateTenant(ctx, a))

	// Two tenants without a hostname do not collide.
	mustCreateTenant(t, s, newTenant())
	mustCreateTenant(t, s, newTenant())
}

// ListFilter.Cell keeps only the tenants placed in that cell, in the usual
// order, and pages within them.
func testTenantListByCell(t *testing.T, s store.Store) {
	ctx := context.Background()

	name := uniqueCell()

	second := newTenant()
	second.Cell = name
	second.CreatedAt = stamp(2 * time.Second)

	first := newTenant()
	first.Cell = name
	first.CreatedAt = stamp(time.Second)

	other := newTenant()
	other.Cell = uniqueCell()

	none := newTenant()

	for _, tn := range []*tenant.Tenant{second, first, other, none} {
		mustCreateTenant(t, s, tn)
	}

	got, err := s.ListTenants(ctx, tenant.ListFilter{Cell: name})
	require.NoError(t, err)
	assert.Equal(t, []id.TenantID{first.ID, second.ID}, tenantIDs(got))

	got, err = s.ListTenants(ctx, tenant.ListFilter{Cell: name, Limit: 1, Offset: 1})
	require.NoError(t, err)
	assert.Equal(t, []id.TenantID{second.ID}, tenantIDs(got))

	got, err = s.ListTenants(ctx, tenant.ListFilter{Cell: uniqueCell()})
	require.NoError(t, err)
	assert.Empty(t, got)
}

func tenantIDs(ts []*tenant.Tenant) []id.TenantID {
	out := make([]id.TenantID, 0, len(ts))
	for _, tn := range ts {
		out = append(out, tn.ID)
	}

	return out
}

// A malformed cell or hostname is invalid input on every write, and a
// malformed cell filter on a list.
func testTenantPlacementInvalidInput(t *testing.T, s store.Store) {
	ctx := context.Background()

	for _, bad := range []string{"Cell1", "cell-1", strings.Repeat("c", 17)} {
		tn := newTenant()
		tn.Cell = bad
		require.ErrorIs(t, s.CreateTenant(ctx, tn), tether.ErrInvalidInput, bad)

		_, err := s.ListTenants(ctx, tenant.ListFilter{Cell: bad})
		require.ErrorIs(t, err, tether.ErrInvalidInput, bad)
	}

	for _, bad := range []string{"Acme.example.com", "acme..example.com", "-acme.example.com", "acme.example.com.", "*.example.com", "acme_1.example.com"} {
		tn := newTenant()
		tn.Hostname = bad
		require.ErrorIs(t, s.CreateTenant(ctx, tn), tether.ErrInvalidInput, bad)
	}

	stored := mustCreateTenant(t, s, newTenant())
	stored.Hostname = "UPPER.example.com"
	require.ErrorIs(t, s.UpdateTenant(ctx, stored), tether.ErrInvalidInput)
}

func assertCellEqual(t *testing.T, want, got *cell.Cell) {
	t.Helper()
	require.NotNil(t, got)
	assert.Equal(t, want.Name, got.Name)
	assert.Equal(t, want.ServerReference, got.ServerReference)
	assert.Equal(t, want.Address, got.Address)
	assert.True(t, want.CreatedAt.Equal(got.CreatedAt), "CreatedAt: want %v got %v", want.CreatedAt, got.CreatedAt)
	assert.True(t, want.UpdatedAt.Equal(got.UpdatedAt), "UpdatedAt: want %v got %v", want.UpdatedAt, got.UpdatedAt)
}

func testCellCRUD(t *testing.T, s store.Store) {
	ctx := context.Background()
	before := time.Now().UTC().Add(-time.Second)

	c := newCell()
	require.NoError(t, s.CreateCell(ctx, c))
	assert.False(t, c.CreatedAt.IsZero())
	assert.True(t, c.CreatedAt.After(before))
	assert.Equal(t, time.UTC, c.CreatedAt.Location())

	got, err := s.GetCell(ctx, c.Name)
	require.NoError(t, err)
	assertCellEqual(t, c, got)

	require.ErrorIs(t, s.CreateCell(ctx, &cell.Cell{Name: c.Name}), tether.ErrConflict)

	created := c.CreatedAt
	c.ServerReference = "other.mqtt.example.com:8883"
	c.Address = ""
	c.CreatedAt = stamp(0)
	require.NoError(t, s.UpdateCell(ctx, c))
	assert.True(t, created.Equal(c.CreatedAt), "Update keeps the stored CreatedAt")
	assert.False(t, c.UpdatedAt.Before(created))

	got, err = s.GetCell(ctx, c.Name)
	require.NoError(t, err)
	assertCellEqual(t, c, got)

	require.NoError(t, s.DeleteCell(ctx, c.Name))

	_, err = s.GetCell(ctx, c.Name)
	require.ErrorIs(t, err, tether.ErrNotFound)

	// Create keeps set timestamps, normalised.
	stamped := newCell()
	stamped.CreatedAt = stamp(time.Second).Add(time.Nanosecond)
	stamped.UpdatedAt = stamp(2 * time.Second)
	require.NoError(t, s.CreateCell(ctx, stamped))
	assert.True(t, stamp(time.Second).Equal(stamped.CreatedAt))

	got, err = s.GetCell(ctx, stamped.Name)
	require.NoError(t, err)
	assertCellEqual(t, stamped, got)
}

func testCellNotFound(t *testing.T, s store.Store) {
	ctx := context.Background()
	name := uniqueCell()

	_, err := s.GetCell(ctx, name)
	require.ErrorIs(t, err, tether.ErrNotFound)
	require.ErrorIs(t, s.UpdateCell(ctx, &cell.Cell{Name: name}), tether.ErrNotFound)
	require.ErrorIs(t, s.DeleteCell(ctx, name), tether.ErrNotFound)
}

func testCellInvalidInput(t *testing.T, s store.Store) {
	ctx := context.Background()

	require.ErrorIs(t, s.CreateCell(ctx, nil), tether.ErrInvalidInput)
	require.ErrorIs(t, s.UpdateCell(ctx, nil), tether.ErrInvalidInput)

	for _, bad := range []*cell.Cell{
		{Name: ""},
		{Name: "Upper"},
		{Name: strings.Repeat("a", 17)},
		{Name: uniqueCell(), ServerReference: "a\nb"},
		{Name: uniqueCell(), Address: "10.0.0.1 :8883"},
	} {
		require.ErrorIs(t, s.CreateCell(ctx, bad), tether.ErrInvalidInput, "%+v", bad)
	}
}

func testCellList(t *testing.T, s store.Store) {
	ctx := context.Background()

	cs := []*cell.Cell{newCell(), newCell(), newCell()}
	for _, c := range cs {
		require.NoError(t, s.CreateCell(ctx, c))
	}

	got, err := s.ListCells(ctx)
	require.NoError(t, err)

	names := make([]string, 0, len(got))
	for _, c := range got {
		names = append(names, c.Name)
	}

	assert.True(t, slices.IsSorted(names), "ListCells orders by name: %v", names)

	for _, c := range cs {
		i := slices.Index(names, c.Name)
		require.GreaterOrEqual(t, i, 0, c.Name)
		assertCellEqual(t, c, got[i])
	}
}
