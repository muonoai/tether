package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/tenantcfg"
)

// TenantLimits is a tenant's limits as stored, the overrides on top of them
// from its per-tenant config, and the result the broker enforces.
type TenantLimits struct {
	Override  tenantcfg.LimitsOverride `json:"override"`
	Stored    tenant.Limits            `json:"stored"`
	Effective tenant.Limits            `json:"effective"`
}

// overlay puts the tenant's limit overrides on t, from the config cache.
// Off, or with nothing read yet and the read failing, t keeps its stored
// limits.
func (s *Tenants) overlay(ctx context.Context, t *tenant.Tenant) {
	if s.cfg == nil {
		return
	}

	o, err := s.cfg.Limits(ctx, tenantcfg.TenantOf(t))
	if err != nil {
		return
	}

	t.Limits = o.Apply(t.Limits)
}

// Effective returns a copy of t, a tenant as stored, with the limits the
// broker should enforce: the overrides read from the per-tenant config now,
// past its cache. It is what goes to Broker.UpdateTenant after a change, so
// the snapshot the cell applies carries the overrides too. When the read
// fails the cached overrides are used, and with none the stored limits.
//
// Never store what it returns: the limits in it are not the tenant's own.
func (s *Tenants) Effective(ctx context.Context, t *tenant.Tenant) *tenant.Tenant {
	cp := *t
	if s.cfg == nil {
		return &cp
	}

	o, err := s.cfg.FreshLimits(ctx, tenantcfg.TenantOf(t))
	if err != nil {
		s.overlay(ctx, &cp)

		return &cp
	}

	cp.Limits = o.Apply(cp.Limits)

	return &cp
}

// Limits returns the tenant's stored limits, its overrides read from the
// per-tenant config now, and the effective limits. Without per-tenant config
// the override is empty and the effective limits are the stored ones. A
// failed read of the config is returned as an error.
func (s *Tenants) Limits(ctx context.Context, tenantID id.TenantID) (*TenantLimits, error) {
	t, err := s.store.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	out := &TenantLimits{Stored: t.Limits, Effective: t.Limits}
	if s.cfg == nil {
		return out, nil
	}

	o, err := s.cfg.FreshLimits(ctx, tenantcfg.TenantOf(t))
	if errors.Is(err, tether.ErrInvalidInput) {
		// A bad value someone wrote straight into the config store: not
		// the caller's input, so not tether.ErrInvalidInput.
		return nil, fmt.Errorf("tether: tenant %s has an invalid %s in its config: %s",
			tenantID, tenantcfg.KeyLimits, err.Error())
	}

	if err != nil {
		return nil, fmt.Errorf("tether: read tenant %s limit overrides: %w", tenantID, err)
	}

	out.Override, out.Effective = o, o.Apply(t.Limits)

	return out, nil
}

// SetLimitsOverride stores o as the tenant's own limit overrides in the
// per-tenant config and returns the tenant as stored. An invalid o wraps
// tether.ErrInvalidInput; without a config store the call wraps
// tether.ErrNotConfigured.
//
// It then writes the tenant record unchanged, which moves its UpdatedAt on,
// and evicts the tenant (its resolve cache entry and its config values) on
// both sides of that write. Pass Effective(ctx, returned) to
// Broker.UpdateTenant: the change then reaches every node as a tenant.updated
// snapshot newer than the one before, and is never undone by an older one
// arriving late. If that write fails after the override was stored, the
// error is returned and the override still reaches live connections at the
// next refresh of the config cache.
func (s *Tenants) SetLimitsOverride(ctx context.Context, tenantID id.TenantID, o tenantcfg.LimitsOverride) (*tenant.Tenant, error) {
	if err := o.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	value, err := json.Marshal(o)
	if err != nil {
		return nil, fmt.Errorf("tether: encode limit overrides: %w", err)
	}

	return s.writeConfig(ctx, tenantID, func(st tenantcfg.Store, ref tenantcfg.Tenant) error {
		return st.SetConfig(ctx, ref, tenantcfg.KeyLimits, value)
	})
}

// DeleteLimitsOverride removes the tenant's own limit overrides, so it gets
// the app-wide ones, if any, else its stored limits. Removing none is not an
// error. It writes and evicts the tenant as SetLimitsOverride does.
func (s *Tenants) DeleteLimitsOverride(ctx context.Context, tenantID id.TenantID) (*tenant.Tenant, error) {
	return s.writeConfig(ctx, tenantID, func(st tenantcfg.Store, ref tenantcfg.Tenant) error {
		return st.DeleteConfig(ctx, ref, tenantcfg.KeyLimits)
	})
}

// writeConfig runs write against the config store for the tenant, then
// writes the tenant record to move its UpdatedAt on, evicting on both sides.
func (s *Tenants) writeConfig(ctx context.Context, tenantID id.TenantID,
	write func(tenantcfg.Store, tenantcfg.Tenant) error,
) (*tenant.Tenant, error) {
	if s.cfgStore == nil {
		return nil, fmt.Errorf("%w: per-tenant config is off", tether.ErrNotConfigured)
	}

	t, err := s.store.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	if werr := write(s.cfgStore, tenantcfg.TenantOf(t)); werr != nil {
		return nil, fmt.Errorf("tether: write tenant %s config: %w", tenantID, werr)
	}

	s.evict(tenantID)

	err = s.store.UpdateTenant(ctx, t)

	s.evict(tenantID)

	if err != nil {
		return nil, err
	}

	return t, nil
}
