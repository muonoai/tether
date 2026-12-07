package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
)

func TestCellsCRUD(t *testing.T) {
	m := memory.New()
	cells := NewCells(m)
	ctx := t.Context()

	_, err := cells.Create(ctx, CreateCellInput{Name: "East"})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	c, err := cells.Create(ctx, CreateCellInput{Name: "east", ServerReference: "east.example.com:8883", Address: "10.0.0.1:8883"})
	require.NoError(t, err)
	assert.Equal(t, "east", c.Name)

	_, err = cells.Create(ctx, CreateCellInput{Name: "east"})
	require.ErrorIs(t, err, tether.ErrConflict)

	ref := "east2.example.com:8883"
	got, err := cells.Update(ctx, "east", UpdateCellInput{ServerReference: &ref})
	require.NoError(t, err)
	assert.Equal(t, ref, got.ServerReference)
	assert.Equal(t, "10.0.0.1:8883", got.Address, "a nil field stays")

	bad := "a b"
	_, err = cells.Update(ctx, "east", UpdateCellInput{Address: &bad})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = cells.Update(ctx, "west", UpdateCellInput{})
	require.ErrorIs(t, err, tether.ErrNotFound)

	all, err := cells.List(ctx)
	require.NoError(t, err)
	require.Len(t, all, 1)

	require.NoError(t, cells.Delete(ctx, "east"))
	require.ErrorIs(t, cells.Delete(ctx, "east"), tether.ErrNotFound)
	require.ErrorIs(t, cells.Delete(ctx, "East"), tether.ErrInvalidInput)
}

// A cell with tenants in it stays until they are moved out.
func TestCellDeleteRefusedWhileTenantsArePlaced(t *testing.T) {
	m := memory.New()
	cells, tenants := NewCells(m), NewTenants(m)
	ctx := t.Context()

	for _, name := range []string{"east", "west"} {
		_, err := cells.Create(ctx, CreateCellInput{Name: name})
		require.NoError(t, err)
	}

	tn, err := tenants.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "org", Cell: "east"})
	require.NoError(t, err)

	require.ErrorIs(t, cells.Delete(ctx, "east"), tether.ErrConflict)

	_, err = tenants.Place(ctx, tn.ID, "west")
	require.NoError(t, err)

	require.NoError(t, cells.Delete(ctx, "east"))
}

func TestCreatePlacesTheTenant(t *testing.T) {
	m := memory.New()
	cells := NewCells(m)
	ctx := t.Context()

	_, err := cells.Create(ctx, CreateCellInput{Name: "east"})
	require.NoError(t, err)

	// No cell and no default: the tenant has none.
	none, err := NewTenants(m).Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o1"})
	require.NoError(t, err)
	assert.Empty(t, none.Cell)

	withDefault := NewTenants(m, WithDefaultCell("east"))

	got, err := withDefault.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o2"})
	require.NoError(t, err)
	assert.Equal(t, "east", got.Cell)

	_, err = withDefault.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o3", Cell: "west"})
	require.ErrorIs(t, err, tether.ErrInvalidInput, "west is not registered")

	_, err = NewTenants(m, WithDefaultCell("north")).Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o4"})
	require.ErrorIs(t, err, tether.ErrInvalidInput, "an unregistered default is refused too")

	stored, err := m.GetTenant(ctx, got.ID)
	require.NoError(t, err)
	assert.Equal(t, "east", stored.Cell)
}

func TestTenantHostname(t *testing.T) {
	m := memory.New()
	svc := NewTenants(m)
	ctx := t.Context()

	a, err := svc.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o1", Hostname: "Acme.MQTT.example.com"})
	require.NoError(t, err)
	assert.Equal(t, "acme.mqtt.example.com", a.Hostname, "hostnames are stored lowercase")

	_, err = svc.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o2", Hostname: "acme.mqtt.example.com"})
	require.ErrorIs(t, err, tether.ErrConflict)

	_, err = svc.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "o3", Hostname: "*.example.com"})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	host := "Other.example.com"
	got, err := svc.Update(ctx, a.ID, UpdateTenantInput{Hostname: &host})
	require.NoError(t, err)
	assert.Equal(t, "other.example.com", got.Hostname)

	found, err := m.GetTenantByHostname(ctx, "other.example.com")
	require.NoError(t, err)
	assert.Equal(t, a.ID, found.ID)

	empty := ""
	got, err = svc.Update(ctx, a.ID, UpdateTenantInput{Hostname: &empty})
	require.NoError(t, err)
	assert.Empty(t, got.Hostname)

	bad := "bad_host"
	_, err = svc.Update(ctx, a.ID, UpdateTenantInput{Hostname: &bad})
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

func TestPlace(t *testing.T) {
	svc, cs := newService(t)
	cells := NewCells(cs)
	ctx := t.Context()

	_, err := cells.Create(ctx, CreateCellInput{Name: "east"})
	require.NoError(t, err)

	tn, err := svc.Create(ctx, CreateTenantInput{AppID: "app", ExternalID: "org"})
	require.NoError(t, err)

	// A resolve fills the cache; Place must evict it.
	_, err = svc.ResolveTenant(ctx, "app", "org")
	require.NoError(t, err)

	_, err = svc.Place(ctx, tn.ID, "west")
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = svc.Place(ctx, tn.ID, "Bad")
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	placed, err := svc.Place(ctx, tn.ID, "east")
	require.NoError(t, err)
	assert.Equal(t, "east", placed.Cell)
	assert.True(t, placed.UpdatedAt.After(tn.UpdatedAt))

	got, err := svc.ResolveTenant(ctx, "app", "org")
	require.NoError(t, err)
	assert.Equal(t, "east", got.Cell, "the cached tenant was evicted")

	// Placing it where it is writes nothing.
	again, err := svc.Place(ctx, tn.ID, "east")
	require.NoError(t, err)
	assert.True(t, again.UpdatedAt.Equal(placed.UpdatedAt))

	_, err = svc.Place(ctx, id.NewTenantID(), "east")
	require.ErrorIs(t, err, tether.ErrNotFound)

	list, err := svc.List(ctx, tenant.ListFilter{Cell: "east"})
	require.NoError(t, err)
	require.Len(t, list, 1)
}
