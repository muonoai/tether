// Package service holds Tether's tenant management on top of a store.
package service

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/store"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/tenantcfg"
)

// resolveTTL is how long ResolveTenant serves a tenant from memory.
const resolveTTL = 30 * time.Second

// CreateTenantInput describes a tenant to create. AppID and ExternalID name
// the host application's own tenant and are required.
//
// Cell places the tenant in a registered cell; empty uses the service's
// default cell (WithDefaultCell), or none. Hostname is the DNS name an SNI
// router routes the tenant's clients by, lowercased; empty gives it none.
type CreateTenantInput struct {
	AppID      string
	ExternalID string
	Name       string
	Limits     tenant.Limits
	Cell       string
	Hostname   string
}

// UpdateTenantInput patches a tenant. A nil field is left unchanged. A
// Hostname of "" clears the tenant's hostname. The cell is not here: Place
// moves a tenant.
type UpdateTenantInput struct {
	Name     *string
	Enabled  *bool
	Limits   *tenant.Limits
	Hostname *string
}

// Tenants manages tenants and resolves the host application's (app, external)
// pair to one.
//
// ResolveTenant keeps a 30 s cache that Update and Delete evict. The cache is
// per process: when several broker nodes share a store, a change made through
// one node reaches the others within 30 s, or at once when every node calls
// Evict for it (a cell's control bus, events.EvictTenantsOnUpdate).
type Tenants struct {
	store store.Store
	now   func() time.Time

	// createMu serialises Create, so two creates in this process cannot both
	// pass the external ID check.
	createMu sync.Mutex

	mu    sync.Mutex
	cache map[externalKey]cacheEntry
	// gen counts evictions. A resolve that started before an eviction must
	// not write its stale result into the cache after it.
	gen uint64

	// onEvict, when set, hears every eviction (WithEvictHook).
	onEvict func(id.TenantID)

	// cfg and cfgStore are the per-tenant config (WithTenantConfig): cfg
	// overlays its limit overrides on every tenant the broker gets, and
	// cfgStore takes the writes. Both nil when it is off.
	cfg      *tenantcfg.Cache
	cfgStore tenantcfg.Store
	// defaultCell is where Create places a tenant that names no cell
	// (WithDefaultCell).
	defaultCell string
}

type externalKey struct{ appID, externalID string }

type cacheEntry struct {
	tenant  tenant.Tenant
	expires time.Time
}

// TenantsOption configures a Tenants.
type TenantsOption func(*Tenants)

// WithEvictHook calls fn with the tenant's ID every time the resolve cache
// drops it: Update (on both sides of the write), Delete and Evict. A cache
// kept beside the service hangs off it, so it is dropped on the same path,
// a cell's tenant.updated included. fn runs after the service's own lock is
// released, on the caller's goroutine, and must be quick.
func WithEvictHook(fn func(tenantID id.TenantID)) TenantsOption {
	return func(t *Tenants) { t.onEvict = fn }
}

// WithTenantConfig overlays the per-tenant limit overrides cache holds on
// every tenant ResolveTenant and Effective return, evicts the cache's values
// of a tenant with the tenant itself, and writes overrides to cfgStore
// (SetLimitsOverride, DeleteLimitsOverride). A nil cfgStore makes those
// writes return tether.ErrNotConfigured; a nil cache turns it all off.
func WithTenantConfig(cache *tenantcfg.Cache, cfgStore tenantcfg.Store) TenantsOption {
	return func(t *Tenants) {
		if cache == nil {
			return
		}

		t.cfg, t.cfgStore = cache, cfgStore
	}
}

// WithDefaultCell makes Create place a tenant that names no cell in cell,
// the deployment's default cell. Without it such a tenant has no cell, which
// a node with placement on reads as the default cell its own config names.
func WithDefaultCell(cell string) TenantsOption {
	return func(t *Tenants) { t.defaultCell = cell }
}

// NewTenants returns a tenant service over s.
func NewTenants(s store.Store, opts ...TenantsOption) *Tenants {
	t := &Tenants{store: s, now: time.Now, cache: make(map[externalKey]cacheEntry)}

	for _, opt := range opts {
		opt(t)
	}

	return t
}

// Create stores a new, enabled tenant. A missing AppID or ExternalID, a cell
// that is not registered, or a malformed hostname wraps
// tether.ErrInvalidInput, and a hostname another tenant holds
// tether.ErrConflict. An ExternalID already used by another tenant, under
// this app or any other, wraps tether.ErrConflict: keysmith and warden isolate
// by tenant ID alone, so two tenants sharing an ExternalID would share keys
// and roles.
//
// The check reads every tenant and is not atomic across processes: broker
// nodes that create tenants on one store at the same moment can both pass it.
// Create tenants through one node, or let the host application guarantee that
// its tenant IDs are unique across apps.
func (s *Tenants) Create(ctx context.Context, in CreateTenantInput) (*tenant.Tenant, error) {
	if in.AppID == "" {
		return nil, fmt.Errorf("%w: app ID is required", tether.ErrInvalidInput)
	}

	if in.ExternalID == "" {
		return nil, fmt.Errorf("%w: external ID is required", tether.ErrInvalidInput)
	}

	placed := in.Cell
	if placed == "" {
		placed = s.defaultCell
	}

	if placed != "" {
		if err := checkCellRegistered(ctx, s.store, placed); err != nil {
			return nil, err
		}
	}

	hostname, err := normalizeHostname(in.Hostname)
	if err != nil {
		return nil, err
	}

	s.createMu.Lock()
	defer s.createMu.Unlock()

	if err := s.checkExternalIDFree(ctx, in.ExternalID); err != nil {
		return nil, err
	}

	t := &tenant.Tenant{
		ID:         id.NewTenantID(),
		AppID:      in.AppID,
		ExternalID: in.ExternalID,
		Name:       in.Name,
		Enabled:    true,
		Limits:     in.Limits,
		Cell:       placed,
		Hostname:   hostname,
	}

	if err := s.store.CreateTenant(ctx, t); err != nil {
		return nil, err
	}

	return t, nil
}

// externalScanPage is how many tenants checkExternalIDFree reads at a time.
const externalScanPage = 200

// checkExternalIDFree returns an error wrapping tether.ErrConflict when any
// tenant already uses externalID.
func (s *Tenants) checkExternalIDFree(ctx context.Context, externalID string) error {
	for offset := 0; ; offset += externalScanPage {
		page, err := s.store.ListTenants(ctx, tenant.ListFilter{Limit: externalScanPage, Offset: offset})
		if err != nil {
			return err
		}

		for _, t := range page {
			if t.ExternalID == externalID {
				return fmt.Errorf("%w: external ID %q is already used by tenant %s under app %q",
					tether.ErrConflict, externalID, t.ID, t.AppID)
			}
		}

		if len(page) < externalScanPage {
			return nil
		}
	}
}

// Get returns the tenant with the given ID.
func (s *Tenants) Get(ctx context.Context, tenantID id.TenantID) (*tenant.Tenant, error) {
	return s.store.GetTenant(ctx, tenantID)
}

// List returns tenants ordered by creation time.
func (s *Tenants) List(ctx context.Context, f tenant.ListFilter) ([]*tenant.Tenant, error) {
	return s.store.ListTenants(ctx, f)
}

// Update applies the set fields of in to the tenant and evicts it from the
// resolve cache.
func (s *Tenants) Update(ctx context.Context, tenantID id.TenantID, in UpdateTenantInput) (*tenant.Tenant, error) {
	t, err := s.store.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	if in.Name != nil {
		t.Name = *in.Name
	}

	if in.Enabled != nil {
		t.Enabled = *in.Enabled
	}

	if in.Limits != nil {
		t.Limits = *in.Limits
	}

	if in.Hostname != nil {
		if t.Hostname, err = normalizeHostname(*in.Hostname); err != nil {
			return nil, err
		}
	}

	return s.write(ctx, t)
}

// Place puts the tenant in cell, which must be registered, and evicts it
// from the resolve cache. Placing a tenant in the cell it is in changes
// nothing and writes nothing.
//
// Place only records where the tenant lives. Hand the result to the
// broker's UpdateTenant, as for any change: the nodes of the cell it left
// then disconnect its clients with 0x9D server moved, and every other cell
// redirects them at CONNECT. Its sessions, queued messages and retained
// messages stay in the old cell (see broker.Broker.ReleaseTenant).
func (s *Tenants) Place(ctx context.Context, tenantID id.TenantID, cellName string) (*tenant.Tenant, error) {
	if err := checkCellRegistered(ctx, s.store, cellName); err != nil {
		return nil, err
	}

	t, err := s.store.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	if t.Cell == cellName {
		return t, nil
	}

	t.Cell = cellName

	return s.write(ctx, t)
}

// write stores t and evicts it from the resolve cache.
func (s *Tenants) write(ctx context.Context, t *tenant.Tenant) (*tenant.Tenant, error) {
	tenantID := t.ID

	// Evict on both sides of the write: before, so a failed write does not
	// leave a reader on a value we were about to replace, and after, so a
	// resolve that read the old row mid-write cannot repopulate the cache.
	s.evict(tenantID)

	err := s.store.UpdateTenant(ctx, t)

	s.evict(tenantID)

	if err != nil {
		return nil, err
	}

	return t, nil
}

// normalizeHostname lowercases name and checks it is a hostname a tenant can
// hold; "" stays "". A malformed one wraps tether.ErrInvalidInput.
func normalizeHostname(name string) (string, error) {
	if name == "" {
		return "", nil
	}

	name = strings.ToLower(name)

	if err := tenant.CheckHostname(name); err != nil {
		return "", fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	return name, nil
}

// Delete removes the tenant. It returns an error wrapping tether.ErrConflict
// while the tenant still has devices.
func (s *Tenants) Delete(ctx context.Context, tenantID id.TenantID) error {
	n, err := s.store.CountDevices(ctx, tenantID)
	if err != nil {
		return err
	}

	if n > 0 {
		return fmt.Errorf("%w: tenant %s still has %d devices", tether.ErrConflict, tenantID, n)
	}

	err = s.store.DeleteTenant(ctx, tenantID)

	s.evict(tenantID)

	return err
}

// ResolveTenant returns the tenant mapped to (appID, externalID), served from
// a 30 s cache. A tenant that does not exist wraps tether.ErrNotFound and is
// not cached. A disabled tenant is returned as is: the caller checks Enabled.
// The returned value is a copy the caller may modify.
//
// With WithTenantConfig its Limits are the effective ones: the stored limits
// with the tenant's overrides on top, read from the config cache (memory,
// once warm). This is what the broker gets at CONNECT and the HTTP publish
// endpoint per request. A config the cache cannot read, and has never read,
// leaves the stored limits; the cache logs the failure.
func (s *Tenants) ResolveTenant(ctx context.Context, appID, externalID string) (*tenant.Tenant, error) {
	k := externalKey{appID, externalID}

	s.mu.Lock()

	if e, ok := s.cache[k]; ok && s.now().Before(e.expires) {
		s.mu.Unlock()

		cp := e.tenant
		s.overlay(ctx, &cp)

		return &cp, nil
	}

	gen := s.gen
	s.mu.Unlock()

	t, err := s.store.GetTenantByExternal(ctx, appID, externalID)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()

	if s.gen == gen {
		s.cache[k] = cacheEntry{tenant: *t, expires: s.now().Add(resolveTTL)}
	}

	s.mu.Unlock()

	cp := *t
	s.overlay(ctx, &cp)

	return &cp, nil
}

// Evict drops the tenant from the resolve cache. Update and Delete do it
// themselves. When several broker nodes share the store, each node calls it
// for a change another node made (events.EvictTenantsOnUpdate on the cell's
// control bus), so the change does not wait out the 30 s cache there.
func (s *Tenants) Evict(tenantID id.TenantID) {
	s.evict(tenantID)
}

// evict drops every cached entry for the tenant, marks its per-tenant config
// stale, then tells the evict hook.
func (s *Tenants) evict(tenantID id.TenantID) {
	s.mu.Lock()

	s.gen++

	for k, e := range s.cache {
		if e.tenant.ID == tenantID {
			delete(s.cache, k)
		}
	}

	s.mu.Unlock()

	if s.cfg != nil {
		s.cfg.Evict(tenantID.String())
	}

	if s.onEvict != nil {
		s.onEvict(tenantID)
	}
}
