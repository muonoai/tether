package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/tenantcfg"
)

// cfgStore is a tenantcfg.Store over maps, keyed by external ID.
type cfgStore struct {
	mu     sync.Mutex
	config map[string]map[string][]byte
	err    error
}

func newCfgStore() *cfgStore { return &cfgStore{config: map[string]map[string][]byte{}} }

func (s *cfgStore) Config(_ context.Context, t tenantcfg.Tenant, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.err != nil {
		return nil, s.err
	}

	if v, ok := s.config[t.ExternalID][key]; ok {
		return v, nil
	}

	return nil, fmt.Errorf("cfg: %w", tether.ErrNotFound)
}

func (s *cfgStore) Secret(context.Context, tenantcfg.Tenant, string) ([]byte, error) {
	return nil, fmt.Errorf("cfg: %w", tether.ErrNotFound)
}

func (s *cfgStore) SetConfig(_ context.Context, t tenantcfg.Tenant, key string, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.config[t.ExternalID] == nil {
		s.config[t.ExternalID] = map[string][]byte{}
	}

	s.config[t.ExternalID][key] = value

	return nil
}

func (s *cfgStore) DeleteConfig(_ context.Context, t tenantcfg.Tenant, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.config[t.ExternalID], key)

	return nil
}

func (s *cfgStore) SetSecret(context.Context, tenantcfg.Tenant, string, []byte) error { return nil }
func (s *cfgStore) DeleteSecret(context.Context, tenantcfg.Tenant, string) error      { return nil }

func newConfiguredService(t *testing.T) (*Tenants, *cfgStore, *countingStore) {
	t.Helper()

	m := memory.New()
	t.Cleanup(func() { _ = m.Close() })

	cs := &countingStore{Store: m}
	st := newCfgStore()
	cache := tenantcfg.NewCache(st, tenantcfg.Config{})
	t.Cleanup(cache.Close)

	return NewTenants(cs, WithTenantConfig(cache, st)), st, cs
}

func ptr[T any](v T) *T { return &v }

func TestResolveOverlaysLimitOverrides(t *testing.T) {
	svc, st, _ := newConfiguredService(t)
	ctx := t.Context()

	tn, err := svc.Create(ctx, CreateTenantInput{
		AppID: "aapp_1", ExternalID: "aorg_1", Limits: tenant.Limits{MaxConnections: 10, Burst: 5},
	})
	require.NoError(t, err)

	other, err := svc.Create(ctx, CreateTenantInput{
		AppID: "aapp_1", ExternalID: "aorg_2", Limits: tenant.Limits{MaxConnections: 10, Burst: 5},
	})
	require.NoError(t, err)

	require.NoError(t, st.SetConfig(ctx, tenantcfg.TenantOf(tn), tenantcfg.KeyLimits, []byte(`{"max_connections": 3}`)))

	got, err := svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)
	assert.Equal(t, tenant.Limits{MaxConnections: 3, Burst: 5}, got.Limits, "the override wins, the rest is stored")

	// The other tenant has none of it.
	got, err = svc.ResolveTenant(ctx, "aapp_1", "aorg_2")
	require.NoError(t, err)
	assert.Equal(t, other.Limits, got.Limits)

	// Get is the record as stored.
	rec, err := svc.Get(ctx, tn.ID)
	require.NoError(t, err)
	assert.Equal(t, 10, rec.Limits.MaxConnections)
}

func TestResolveKeepsStoredLimitsWhenConfigIsDown(t *testing.T) {
	svc, st, _ := newConfiguredService(t)
	ctx := t.Context()

	_, err := svc.Create(ctx, CreateTenantInput{AppID: "aapp_1", ExternalID: "aorg_1", Limits: tenant.Limits{MaxConnections: 10}})
	require.NoError(t, err)

	st.mu.Lock()
	st.err = errors.New("vault down")
	st.mu.Unlock()

	got, err := svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err, "a config outage does not refuse the CONNECT")
	assert.Equal(t, 10, got.Limits.MaxConnections)
}

func TestSetLimitsOverride(t *testing.T) {
	svc, st, cs := newConfiguredService(t)
	ctx := t.Context()

	tn, err := svc.Create(ctx, CreateTenantInput{AppID: "aapp_1", ExternalID: "aorg_1", Limits: tenant.Limits{MaxConnections: 10}})
	require.NoError(t, err)

	// Warm the resolve cache and the config cache.
	_, err = svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)

	before := cs.byExternal.Load()

	_, err = svc.SetLimitsOverride(ctx, tn.ID, tenantcfg.LimitsOverride{MaxConnections: ptr(-1)})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	rec, err := svc.SetLimitsOverride(ctx, tn.ID, tenantcfg.LimitsOverride{MaxConnections: ptr(2)})
	require.NoError(t, err)
	assert.Equal(t, 10, rec.Limits.MaxConnections, "the record keeps its own limits")
	assert.True(t, rec.UpdatedAt.After(tn.UpdatedAt), "the write moves UpdatedAt on, so the cell orders the snapshot")

	b, err := st.Config(ctx, tenantcfg.TenantOf(tn), tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_connections": 2}`, string(b))

	// The next resolve reads the store again and gets the override at once.
	got, err := svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)
	assert.Equal(t, before+1, cs.byExternal.Load())
	assert.Equal(t, 2, got.Limits.MaxConnections)

	assert.Equal(t, 2, svc.Effective(ctx, rec).Limits.MaxConnections)

	lim, err := svc.Limits(ctx, tn.ID)
	require.NoError(t, err)
	assert.Equal(t, 10, lim.Stored.MaxConnections)
	assert.Equal(t, 2, lim.Effective.MaxConnections)
	assert.Equal(t, 2, *lim.Override.MaxConnections)

	// Removing it gives the stored limits back.
	_, err = svc.DeleteLimitsOverride(ctx, tn.ID)
	require.NoError(t, err)

	got, err = svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)
	assert.Equal(t, 10, got.Limits.MaxConnections)

	_, err = svc.DeleteLimitsOverride(ctx, tn.ID)
	require.NoError(t, err, "removing none is not an error")
}

func TestEffectivePicksUpChangesMadeInTheStore(t *testing.T) {
	svc, st, _ := newConfiguredService(t)
	ctx := t.Context()

	tn, err := svc.Create(ctx, CreateTenantInput{AppID: "aapp_1", ExternalID: "aorg_1", Limits: tenant.Limits{MaxConnections: 10}})
	require.NoError(t, err)

	_, err = svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)

	// Written past Tether, as an operator in vault's dashboard would.
	require.NoError(t, st.SetConfig(ctx, tenantcfg.TenantOf(tn), tenantcfg.KeyLimits, []byte(`{"max_sessions": 4}`)))

	// The PATCH path sends Effective to the broker: it reads past the
	// cache, so the snapshot does not undo the change.
	name := "renamed"
	updated, err := svc.Update(ctx, tn.ID, UpdateTenantInput{Name: &name})
	require.NoError(t, err)
	assert.Equal(t, 4, svc.Effective(ctx, updated).Limits.MaxSessions)
	assert.Zero(t, updated.Limits.MaxSessions, "Update returns the record as stored")
}

func TestTenantConfigOff(t *testing.T) {
	svc, _ := newService(t)
	ctx := t.Context()

	tn, err := svc.Create(ctx, CreateTenantInput{AppID: "aapp_1", ExternalID: "aorg_1", Limits: tenant.Limits{MaxConnections: 10}})
	require.NoError(t, err)

	_, err = svc.SetLimitsOverride(ctx, tn.ID, tenantcfg.LimitsOverride{MaxConnections: ptr(2)})
	require.ErrorIs(t, err, tether.ErrNotConfigured)

	_, err = svc.DeleteLimitsOverride(ctx, tn.ID)
	require.ErrorIs(t, err, tether.ErrNotConfigured)

	lim, err := svc.Limits(ctx, tn.ID)
	require.NoError(t, err)
	assert.Equal(t, lim.Stored, lim.Effective)
	assert.True(t, lim.Override.IsZero())

	assert.Equal(t, *tn, *svc.Effective(ctx, tn))

	// WithTenantConfig(nil, nil) is off too.
	off := NewTenants(memory.New(), WithTenantConfig(nil, nil))
	_, err = off.SetLimitsOverride(ctx, tn.ID, tenantcfg.LimitsOverride{})
	require.ErrorIs(t, err, tether.ErrNotConfigured)
}

func TestUpdateEvictsTenantConfig(t *testing.T) {
	m := memory.New()
	t.Cleanup(func() { _ = m.Close() })

	st := newCfgStore()
	cache := tenantcfg.NewCache(st, tenantcfg.Config{CacheTTL: time.Hour})
	t.Cleanup(cache.Close)

	svc := NewTenants(m, WithTenantConfig(cache, st))
	ctx := t.Context()

	tn, err := svc.Create(ctx, CreateTenantInput{AppID: "aapp_1", ExternalID: "aorg_1"})
	require.NoError(t, err)

	_, err = svc.ResolveTenant(ctx, "aapp_1", "aorg_1")
	require.NoError(t, err)

	require.NoError(t, st.SetConfig(ctx, tenantcfg.TenantOf(tn), tenantcfg.KeyLimits, []byte(`{"burst": 7}`)))

	// Within an hour's TTL, only an eviction (a cell's tenant.updated calls
	// Evict) makes the cache read again.
	svc.Evict(tn.ID)

	require.Eventually(t, func() bool {
		got, rerr := svc.ResolveTenant(ctx, "aapp_1", "aorg_1")

		return rerr == nil && got.Limits.Burst == 7
	}, 2*time.Second, 5*time.Millisecond)
}
