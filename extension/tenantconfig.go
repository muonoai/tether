package extension

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/xraph/vault"
	"github.com/xraph/vessel"

	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/tenantcfg"
)

// applyWait bounds sending one tenant whose overrides changed to the
// broker: reading the tenant and its overrides, and the publish.
const applyWait = 10 * time.Second

// tenantConfig is what Start builds for per-tenant config: the store (vault,
// or the one WithTenantConfigStore gave), the cache in front of it, and the
// refresh of the live tenants' values. nil when tenant_config is off, and
// every method is a no-op on nil.
type tenantConfig struct {
	log   *slog.Logger
	store tenantcfg.Store
	cache *tenantcfg.Cache

	// apply sends a tenant whose limit overrides changed to the broker. Set
	// by run, cleared by stop, under mu, with stopped refusing new work.
	mu      sync.Mutex
	apply   func(tenantcfg.Tenant)
	stopped bool

	runStop context.CancelFunc
	wg      sync.WaitGroup
}

// newTenantConfig resolves the store when tenant_config is on: the one
// WithTenantConfigStore gave, else vault from the container
// (ErrVaultRequired without it). Off, it returns nil and nothing is read.
func (e *Extension) newTenantConfig(log *slog.Logger) (*tenantConfig, error) {
	cfg := e.config.TenantConfig
	if !cfg.Enabled {
		return nil, nil //nolint:nilnil // off is a nil *tenantConfig, whose methods do nothing.
	}

	st := e.cfgStore
	if st == nil {
		v, err := vessel.Inject[*vault.Vault](e.App().Container())
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrVaultRequired, err)
		}

		st = vaultStore{v: v}
	}

	tc := &tenantConfig{log: log, store: st}
	tc.cache = tenantcfg.NewCache(st, cfg, tenantcfg.WithLogger(log), tenantcfg.WithOnChange(tc.changed))

	return tc, nil
}

// tenantsOption hands the cache and the store to the tenant service, which
// overlays the overrides on the tenants it resolves and evicts the cache
// with them (so a cell's tenant.updated reaches it too).
func (tc *tenantConfig) tenantsOption() service.TenantsOption {
	if tc == nil {
		return service.WithTenantConfig(nil, nil)
	}

	return service.WithTenantConfig(tc.cache, tc.store)
}

// changed hears the cache find a value that changed in the store. A change
// of a tenant's limit overrides goes to the broker as a tenant update.
func (tc *tenantConfig) changed(t tenantcfg.Tenant, kind tenantcfg.Kind, name string) {
	if kind != tenantcfg.KindConfig || name != tenantcfg.KeyLimits {
		return
	}

	tc.mu.Lock()
	apply := tc.apply
	tc.mu.Unlock()

	if apply != nil {
		apply(t)
	}
}

// run binds the change hook to the running broker and starts the refresh:
// every RefreshInterval, the values of the node's live tenants are read
// again, so a change made in vault directly reaches connections that never
// reconnect.
//
// A changed override goes out through Broker.UpdateTenant with the tenant
// as stored and its overrides read now: in a cell that is a tenant.updated
// event, applied by every node, the same way a PATCH of the tenant reaches
// them. Several nodes may notice one change and each send it; the snapshots
// are the same, so applying it twice changes nothing.
func (tc *tenantConfig) run(cfg tenantcfg.Config, tenants *service.Tenants, b *broker.Broker) {
	if tc == nil {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	tc.runStop = cancel

	tc.mu.Lock()
	tc.apply = func(t tenantcfg.Tenant) {
		tc.mu.Lock()
		defer tc.mu.Unlock()

		if tc.stopped {
			return
		}

		tc.wg.Go(func() { tc.send(ctx, tenants, b, t) })
	}
	tc.mu.Unlock()

	interval := cfg.RefreshInterval
	if interval <= 0 {
		interval = tenantcfg.DefaultConfig().RefreshInterval
	}

	tc.wg.Go(func() {
		tick := time.NewTicker(interval)
		defer tick.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				tc.cache.Refresh(b.LiveTenants())
			}
		}
	})
}

// send reads the tenant and its overrides and gives the broker the result.
// A tenant gone since is nothing to send.
func (tc *tenantConfig) send(ctx context.Context, tenants *service.Tenants, b *broker.Broker, t tenantcfg.Tenant) {
	ctx, cancel := context.WithTimeout(ctx, applyWait)
	defer cancel()

	tid, err := id.ParseTenantID(t.ID)
	if err != nil {
		return
	}

	rec, err := tenants.Get(ctx, tid)
	if err != nil {
		tc.log.Debug("tether: tenant config changed, but the tenant could not be read", slog.String("tenant", t.ID), slog.Any("error", err))

		return
	}

	tc.log.Info("tether: tenant limit overrides changed in the config store, updating its connections", slog.String("tenant", t.ID))

	b.UpdateTenant(tenants.Effective(ctx, rec))
}

// stop ends the refresh and the sends in flight, then closes the cache.
// Called before the broker stops.
func (tc *tenantConfig) stop() {
	if tc == nil {
		return
	}

	tc.mu.Lock()
	tc.stopped, tc.apply = true, nil
	tc.mu.Unlock()

	if tc.runStop != nil {
		tc.runStop()
	}

	tc.wg.Wait()
	tc.cache.Close()
}

// cacheOrNil is the cache, nil when per-tenant config is off.
func (tc *tenantConfig) cacheOrNil() *tenantcfg.Cache {
	if tc == nil {
		return nil
	}

	return tc.cache
}
