package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pahov3 "github.com/eclipse/paho.mqtt.golang"
	pahov3packets "github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/forge"
	"github.com/xraph/vault"
	vscope "github.com/xraph/vault/scope"
	"github.com/xraph/vessel"

	"github.com/muonoai/tether/tenantcfg"
)

// tenantConfigYAML turns per-tenant config on and names vault's app, the way
// an operator writes it.
const tenantConfigYAML = `tether:
  tenant_config:
    enabled: true
vault:
  app_id: tether-bin
`

// tenantConfigOn reads tenantConfigYAML into cfg and returns the app options
// that point Forge's config loader at the same file, so vault's section
// reaches vault's extension.
func tenantConfigOn(t *testing.T, cfg *config) []forge.AppOption {
	t.Helper()

	path := filepath.Join(t.TempDir(), "tether.yaml")
	require.NoError(t, os.WriteFile(path, []byte(tenantConfigYAML), 0o600))

	file, err := loadConfig(path, true)
	require.NoError(t, err)
	require.True(t, file.Tether.TenantConfig.Enabled)

	cfg.Tether.TenantConfig = file.Tether.TenantConfig

	return append(configSource(path), forge.WithEnableConfigAutoDiscovery(true))
}

// overrideEnforced puts a connection limit of one on a fresh tenant through
// the admin API and checks a second device connection is refused at CONNECT,
// and that the override lives in vault under the app the file named.
func overrideEnforced(t *testing.T, s *started) {
	t.Helper()

	v, err := vessel.Inject[*vault.Vault](s.app.Container())
	require.NoError(t, err, "vault runs in the binary")
	assert.Equal(t, "tether-bin", v.AppID(), "vault's own config section applies")
	require.NotNil(t, s.ext.TenantConfig())

	tid := s.tenant(t)
	s.role(t, tid, "sensor", []string{"up"}, nil)
	user, pass := s.device(t, tid, "pump", "sensor")

	m := s.do(t, http.MethodPut, "/tether/v1/tenants/"+tid+"/limits/override", testToken,
		map[string]any{"max_connections": 1}, http.StatusOK)
	assert.Equal(t, map[string]any{"max_connections": float64(1)}, m["override"])
	assert.InDelta(t, 1, m["effective"].(map[string]any)["max_connections"], 0)

	got := s.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/limits", testToken, nil, http.StatusOK)
	assert.InDelta(t, 1, got["effective"].(map[string]any)["max_connections"], 0)

	addr := s.ext.Broker().Addr().String()
	c := s.dial(t, addr, "pump-1", user, pass)
	publish(t, c, "up", "1")

	// The second connection is over the override: 0x97, which 3.1.1 reads
	// as server unavailable.
	tok := pahov3.NewClient(pahov3.NewClientOptions().AddBroker("tcp://" + addr).SetClientID("pump-2").
		SetUsername(user).SetPassword(pass).SetProtocolVersion(4).SetAutoReconnect(false).
		SetConnectRetry(false).SetConnectTimeout(waitTimeout)).Connect()
	require.True(t, tok.WaitTimeout(waitTimeout))
	require.ErrorIs(t, tok.Error(), pahov3packets.ErrorRefusedServerUnavailable)

	// It lives in vault, as the tenant's override of tether.limits.
	ov, err := v.Overrides().Resolve(vscope.WithScope(t.Context(), "tether-bin", testOrg, "", ""),
		tenantcfg.KeyLimits, "tether-bin")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"max_connections": float64(1)}, ov)

	s.do(t, http.MethodDelete, "/tether/v1/tenants/"+tid+"/limits/override", testToken, nil, http.StatusNoContent)
	s.dial(t, addr, "pump-2", user, pass)
}

// The binary starts with tenant_config on, on SQLite: vault runs on the
// binary's database with its tables migrated, a PUT of a tenant's limit
// override succeeds, and the override is enforced at CONNECT.
func TestBinaryTenantConfig(t *testing.T) {
	cfg := testConfig(t)
	opts := tenantConfigOn(t, &cfg)

	overrideEnforced(t, startWith(t, cfg, opts...))
}

// The binary registers vault only for tenant_config.
func TestBinaryRegistersVaultOnlyWhenOn(t *testing.T) {
	s := start(t, testConfig(t), testToken, false)

	_, err := vessel.Inject[*vault.Vault](s.app.Container())
	assert.Error(t, err, "vault with tenant_config off")
	assert.Nil(t, s.ext.TenantConfig())
}

// The same on PostgreSQL, and the binary started again on the same database
// still has the override: vault's migrations run a second time over the
// tables they made.
func TestBinaryTenantConfigOnPostgres(t *testing.T) {
	cfg, dsn := postgresConfig(t)
	require.NoError(t, applyDatabase(&cfg, ""))

	opts := tenantConfigOn(t, &cfg)
	s := startWith(t, cfg, opts...)
	overrideEnforced(t, s)

	tid := s.tenant2(t)
	s.do(t, http.MethodPut, "/tether/v1/tenants/"+tid+"/limits/override", testToken,
		map[string]any{"max_connections": 3}, http.StatusOK)

	ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
	defer cancel()

	require.NoError(t, s.app.Stop(ctx))

	cfg.Tether.Broker.DataDir = t.TempDir()
	cfg.Server.Database.DSN = dsn
	s2 := startWith(t, cfg, opts...)

	got := s2.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/limits", testToken, nil, http.StatusOK)
	assert.InDelta(t, 3, got["effective"].(map[string]any)["max_connections"], 0, "the override survives a restart")
}

// tenant2 makes a second tenant, under its own external ID.
func (s *started) tenant2(t *testing.T) string {
	t.Helper()

	res := s.do(t, http.MethodPost, "/tether/v1/tenants", testToken,
		map[string]any{"app_id": testApp, "external_id": "aorg_2", "name": "Zeta"}, http.StatusCreated)

	return res["id"].(string)
}

// dashboardPost sends one dashboard envelope with no credentials and returns
// the status and body.
func dashboardPost(t *testing.T, s *started, body string) (int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, s.srv.URL+"/dashboard/api/dashboard/v1",
		strings.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)

	defer resp.Body.Close()

	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(raw)
}

// Vault's dashboard intents check no caller and act on all of vault's app,
// so the binary leaves them out of a dashboard whose auth is off: an
// anonymous caller can't list or write vault's secrets or a tenant's
// override there. With --insecure-admin, which serves every dashboard caller
// as an operator, they are in.
func TestBinaryVaultDashboardNeedsInsecure(t *testing.T) {
	const list = `{"envelope":"v1","kind":"query","contributor":"vault","intent":"secrets.list","intentVersion":1}`

	cfg := testConfig(t)
	opts := tenantConfigOn(t, &cfg)
	s := startWith(t, cfg, opts...)

	code, body := dashboardPost(t, s, list)
	assert.NotEqual(t, http.StatusOK, code, "body: %s", body)
	assert.NotContains(t, body, `"ok":true`)

	cfg = testConfig(t)
	opts = tenantConfigOn(t, &cfg)
	open := startOpts(t, cfg, "", true, opts...)

	code, body = dashboardPost(t, open, list)
	assert.Equal(t, http.StatusOK, code, "body: %s", body)
	assert.Contains(t, body, `"ok":true`)
}
