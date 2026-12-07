package extension

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/xraph/vault"
	vconfig "github.com/xraph/vault/config"
	"github.com/xraph/vault/configmgr"
	vscope "github.com/xraph/vault/scope"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/scope"
	"github.com/muonoai/tether/tenantcfg"
)

// ErrVaultRequired is returned by Start when per-tenant config is enabled,
// no store was given with WithTenantConfigStore and no *vault.Vault is in
// the container.
var ErrVaultRequired = errors.New("tether: per-tenant config needs vault; " +
	"register vault's extension (github.com/xraph/vault/extension), " +
	"pass a store with WithTenantConfigStore, or set tenant_config.enabled to false")

// vaultStore keeps per-tenant config and secrets in vault, as a
// tenantcfg.Store.
//
// Everything lives under vault's own app ID (vault.AppID()), the app its
// dashboard and config manager work on, and a tenant is vault's tenant named
// by the tenant's ExternalID. Tether refuses to create two tenants with one
// ExternalID under any apps (service.Tenants.Create), so the ExternalID
// alone tells tenants apart there. A config key is a vault config entry of
// type json: the app-level value applies to every tenant without its own
// override, and a tenant's own value is a vault override. A secret is a
// vault secret of the tenant, encrypted when vault has a key, with no
// app-level fallback.
type vaultStore struct {
	v *vault.Vault
}

var _ tenantcfg.Store = vaultStore{}

// vaultEntryDescription describes the app-level entry SetConfig creates for
// a key that has none yet.
const vaultEntryDescription = "Tether per-tenant setting. This app-level value applies to every tenant " +
	"without an override of its own; an empty object changes nothing."

// scoped returns ctx with the tenant in every scope the call can meet:
// vault's own (app and tenant), and keysmith's, warden's and forge's
// (scope.With), so no layer that reads one of them sees another tenant.
func (s vaultStore) scoped(ctx context.Context, t tenantcfg.Tenant) (context.Context, error) {
	if err := t.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	ctx = scope.With(ctx, t.AppID, t.ExternalID)

	return vscope.WithScope(ctx, s.v.AppID(), t.ExternalID, "", ""), nil
}

// Config returns the tenant's override of key, else the app-level value.
func (s vaultStore) Config(ctx context.Context, t tenantcfg.Tenant, key string) ([]byte, error) {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return nil, err
	}

	v, err := s.v.Overrides().Resolve(ctx, key, s.v.AppID())
	if err != nil {
		return nil, vaultErr("read config", key, err)
	}

	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("tether/vault: encode config %q: %w", key, err)
	}

	return b, nil
}

// Secret returns the tenant's own secret.
func (s vaultStore) Secret(ctx context.Context, t tenantcfg.Tenant, name string) ([]byte, error) {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return nil, err
	}

	sec, err := s.v.Secrets().Get(ctx, name, s.v.AppID())
	if err != nil {
		return nil, vaultErr("read secret", name, err)
	}

	return sec.Value, nil
}

// SetConfig stores value, a JSON object, as the tenant's override of key.
// A key with no app-level entry gets one first, holding an empty object,
// since vault keeps an override only for an entry that exists.
func (s vaultStore) SetConfig(ctx context.Context, t tenantcfg.Tenant, key string, value []byte) error {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return err
	}

	var obj map[string]any
	if jerr := json.Unmarshal(value, &obj); jerr != nil || obj == nil {
		return fmt.Errorf("%w: tether/vault: config %q must be a JSON object", tether.ErrInvalidInput, key)
	}

	mgr := s.v.ConfigManager()

	_, err = mgr.SetOverride(ctx, key, t.ExternalID, obj)
	if errors.Is(err, vault.ErrConfigNotFound) {
		_, cerr := mgr.Create(ctx, configmgr.CreateInput{
			Key: key, ValueType: "json", Description: vaultEntryDescription, Value: map[string]any{},
		})
		if cerr != nil && !errors.Is(cerr, vault.ErrConfigExists) {
			return vaultErr("create config", key, cerr)
		}

		_, err = mgr.SetOverride(ctx, key, t.ExternalID, obj)
	}

	if err != nil {
		return vaultErr("write config", key, err)
	}

	return nil
}

// DeleteConfig removes the tenant's override of key.
func (s vaultStore) DeleteConfig(ctx context.Context, t tenantcfg.Tenant, key string) error {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return err
	}

	err = s.v.ConfigManager().DeleteOverride(ctx, key, t.ExternalID)
	if err != nil && !errors.Is(err, vault.ErrOverrideNotFound) {
		return vaultErr("delete config", key, err)
	}

	return nil
}

// SetSecret stores the tenant's secret, as a new version when it has one.
func (s vaultStore) SetSecret(ctx context.Context, t tenantcfg.Tenant, name string, value []byte) error {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return err
	}

	if _, err := s.v.Secrets().Set(ctx, name, value, s.v.AppID()); err != nil {
		return vaultErr("write secret", name, err)
	}

	return nil
}

// DeleteSecret removes the tenant's secret and its versions.
func (s vaultStore) DeleteSecret(ctx context.Context, t tenantcfg.Tenant, name string) error {
	ctx, err := s.scoped(ctx, t)
	if err != nil {
		return err
	}

	err = s.v.Secrets().Delete(ctx, name, s.v.AppID())
	if err != nil && !errors.Is(err, vault.ErrSecretNotFound) {
		return vaultErr("delete secret", name, err)
	}

	return nil
}

// vaultErr wraps a vault error, mapping its not-found errors to
// tether.ErrNotFound and its validation refusals to tether.ErrInvalidInput.
func vaultErr(op, name string, err error) error {
	var verr *vconfig.ValidationError

	switch {
	case errors.Is(err, vault.ErrConfigNotFound), errors.Is(err, vault.ErrOverrideNotFound),
		errors.Is(err, vault.ErrSecretNotFound):
		return fmt.Errorf("tether/vault: %s %q: %w: %w", op, name, tether.ErrNotFound, err)
	case errors.As(err, &verr):
		return fmt.Errorf("tether/vault: %s %q: %w: %w", op, name, tether.ErrInvalidInput, err)
	}

	return fmt.Errorf("tether/vault: %s %q: %w", op, name, err)
}
