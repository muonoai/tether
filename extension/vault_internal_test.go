package extension

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/forge"
	"github.com/xraph/vault"
	"github.com/xraph/vault/configmgr"
	vscope "github.com/xraph/vault/scope"
	vmemory "github.com/xraph/vault/store/memory"
	"github.com/xraph/warden"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/scope"
	"github.com/muonoai/tether/tenantcfg"
)

// newTestVault is a vault on its memory store under app "tether-test", with
// an encryption key so secrets are stored encrypted.
func newTestVault(t *testing.T) *vault.Vault {
	t.Helper()

	v, err := vault.New(
		vault.WithStore(vmemory.New()),
		vault.WithAppID("tether-test"),
		vault.WithEncryptionKey([]byte("0123456789abcdef0123456789abcdef")),
	)
	require.NoError(t, err)

	return v
}

var (
	vaultAcme   = tenantcfg.Tenant{ID: "ttnt_acme", AppID: "aapp_1", ExternalID: "aorg_acme"}
	vaultGlobex = tenantcfg.Tenant{ID: "ttnt_globex", AppID: "aapp_2", ExternalID: "aorg_globex"}
)

func TestVaultStoreConfig(t *testing.T) {
	v := newTestVault(t)
	s := vaultStore{v: v}
	ctx := t.Context()

	_, err := s.Config(ctx, vaultAcme, tenantcfg.KeyLimits)
	require.ErrorIs(t, err, tether.ErrNotFound, "no entry yet")

	// The first write makes the app-level entry ({}) and the override.
	require.NoError(t, s.SetConfig(ctx, vaultAcme, tenantcfg.KeyLimits, []byte(`{"max_connections": 3}`)))

	b, err := s.Config(ctx, vaultAcme, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_connections": 3}`, string(b))

	// globex has no override and reads the app's empty object.
	b, err = s.Config(ctx, vaultGlobex, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{}`, string(b))

	entry, err := v.Config().Get(ctx, tenantcfg.KeyLimits, "")
	require.NoError(t, err)
	assert.Equal(t, "json", entry.ValueType)

	// An app-level value an operator sets in vault reaches every tenant
	// without its own, and only them.
	var appValue any = map[string]any{"burst": 9}

	_, err = v.ConfigManager().Update(ctx, tenantcfg.KeyLimits, configmgr.UpdateInput{Value: &appValue})
	require.NoError(t, err)

	b, err = s.Config(ctx, vaultGlobex, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"burst": 9}`, string(b))

	b, err = s.Config(ctx, vaultAcme, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_connections": 3}`, string(b))

	// Replacing and removing the override.
	require.NoError(t, s.SetConfig(ctx, vaultAcme, tenantcfg.KeyLimits, []byte(`{"max_connections": 4}`)))

	b, err = s.Config(ctx, vaultAcme, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_connections": 4}`, string(b))

	require.NoError(t, s.DeleteConfig(ctx, vaultAcme, tenantcfg.KeyLimits))
	require.NoError(t, s.DeleteConfig(ctx, vaultAcme, tenantcfg.KeyLimits), "removing none is not an error")

	b, err = s.Config(ctx, vaultAcme, tenantcfg.KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"burst": 9}`, string(b))

	for _, bad := range []string{`[1, 2]`, `"text"`, `null`, `not json`} {
		err = s.SetConfig(ctx, vaultAcme, tenantcfg.KeyLimits, []byte(bad))
		require.ErrorIs(t, err, tether.ErrInvalidInput, bad)
	}
}

func TestVaultStoreSecrets(t *testing.T) {
	v := newTestVault(t)
	s := vaultStore{v: v}
	ctx := t.Context()

	require.NoError(t, s.SetSecret(ctx, vaultAcme, "tether.s3", []byte("acme-key")))

	got, err := s.Secret(ctx, vaultAcme, "tether.s3")
	require.NoError(t, err)
	assert.Equal(t, "acme-key", string(got))

	_, err = s.Secret(ctx, vaultGlobex, "tether.s3")
	require.ErrorIs(t, err, tether.ErrNotFound, "one tenant never reads another's secret")

	// An app-level secret of the same name (tenant "") is not a fallback.
	_, err = v.Secrets().Set(context.Background(), "tether.shared", []byte("app"), "")
	require.NoError(t, err)

	_, err = s.Secret(ctx, vaultAcme, "tether.shared")
	require.ErrorIs(t, err, tether.ErrNotFound)

	// Stored encrypted, under the tenant.
	meta, err := v.Secrets().GetMeta(vscope.WithTenantID(ctx, "aorg_acme"), "tether.s3", "")
	require.NoError(t, err)
	assert.Equal(t, "aorg_acme", meta.TenantID)

	require.NoError(t, s.SetSecret(ctx, vaultAcme, "tether.s3", []byte("acme-key-2")))

	got, err = s.Secret(ctx, vaultAcme, "tether.s3")
	require.NoError(t, err)
	assert.Equal(t, "acme-key-2", string(got))

	require.NoError(t, s.DeleteSecret(ctx, vaultAcme, "tether.s3"))
	require.NoError(t, s.DeleteSecret(ctx, vaultAcme, "tether.s3"), "removing none is not an error")

	_, err = s.Secret(ctx, vaultAcme, "tether.s3")
	require.ErrorIs(t, err, tether.ErrNotFound)
}

// A tenant with no external ID never reaches vault, which would read and
// write it as the app.
func TestVaultStoreRefusesAnEmptyTenant(t *testing.T) {
	v := newTestVault(t)
	s := vaultStore{v: v}
	ctx := t.Context()

	bad := tenantcfg.Tenant{ID: "ttnt_x", AppID: "aapp_1"}

	require.ErrorIs(t, s.SetSecret(ctx, bad, "tether.s3", []byte("x")), tether.ErrInvalidInput)
	require.ErrorIs(t, s.SetConfig(ctx, bad, tenantcfg.KeyLimits, []byte(`{}`)), tether.ErrInvalidInput)

	_, err := s.Secret(ctx, bad, "tether.s3")
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = s.Config(ctx, bad, tenantcfg.KeyLimits)
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = v.Secrets().Get(ctx, "tether.s3", "")
	require.ErrorIs(t, err, vault.ErrSecretNotFound, "nothing was written at app level")
}

// Every call carries the tenant in vault's scope and in keysmith's,
// warden's and forge's (scope.With), whatever scope the caller's context had.
func TestVaultStoreSetsEveryScope(t *testing.T) {
	s := vaultStore{v: newTestVault(t)}

	outer := scope.With(context.Background(), "aapp_other", "aorg_other")
	outer = vscope.WithScope(outer, "other-app", "aorg_other", "", "")

	ctx, err := s.scoped(outer, vaultAcme)
	require.NoError(t, err)

	app, tid, _, _ := vscope.FromContext(ctx)
	assert.Equal(t, "tether-test", app)
	assert.Equal(t, "aorg_acme", tid)

	fs, ok := forge.ScopeFrom(ctx)
	require.True(t, ok)
	assert.Equal(t, "aapp_1", fs.AppID())
	assert.Equal(t, "aorg_acme", fs.OrgID())

	wapp, wtenant := warden.ScopeFromContext(ctx)
	assert.Equal(t, "aapp_1", wapp)
	assert.Equal(t, "aorg_acme", wtenant)

	// keysmith reads forge's scope first (scope.With's own test pins its
	// fallback), so the forge check above covers it.
}
