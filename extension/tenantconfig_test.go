package extension_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/forge"
	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"
	"github.com/xraph/forge/extensions/dashboard/contract/dispatcher"
	keysmithext "github.com/xraph/keysmith/extension"
	"github.com/xraph/vault"
	"github.com/xraph/vault/configmgr"
	vaultext "github.com/xraph/vault/extension"
	vscope "github.com/xraph/vault/scope"
	vmemory "github.com/xraph/vault/store/memory"
	"github.com/xraph/vessel"
	"github.com/xraph/warden"
	wardenext "github.com/xraph/warden/extension"

	"github.com/muonoai/tether/cluster/clustertest"
	"github.com/muonoai/tether/extension"
	"github.com/muonoai/tether/tenantcfg"
)

// vaultEnv is the stack with vault's extension and tenant_config on.
type vaultEnv struct {
	*env
	vault *vault.Vault
}

// startWithVault boots keysmith, warden, vault (memory store, app
// "tether-test") and tether with tenant_config on, refreshing every 100 ms.
func startWithVault(t *testing.T, opts ...extension.Option) *vaultEnv {
	t.Helper()

	app := newApp(t)
	ext := extension.New(append([]extension.Option{
		extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithTenantConfig(tenantcfg.Config{
			Enabled: true, CacheTTL: 100 * time.Millisecond, RefreshInterval: 100 * time.Millisecond,
		}),
	}, opts...)...)

	vx := vaultext.New(vaultext.WithAppID("tether-test"), vaultext.WithStore(vmemory.New()), vaultext.WithDisableRoutes())

	require.NoError(t, boot(t, app, ext.Keysmith(keysmithext.WithDisableRoutes()), ext.Warden(wardenext.WithDisableRoutes()), vx, ext))

	wd, err := vessel.Inject[*warden.Engine](app.Container())
	require.NoError(t, err)

	v, err := vessel.Inject[*vault.Vault](app.Container())
	require.NoError(t, err)

	srv := newServer(t, app)

	return &vaultEnv{env: &env{t: t, base: "/tether", app: app, ext: ext, srv: srv, wd: wd}, vault: v}
}

func TestStartRefusesTenantConfigWithoutVault(t *testing.T) {
	err := startBare(t, extension.WithTenantConfig(tenantcfg.Config{Enabled: true}))
	require.ErrorIs(t, err, extension.ErrVaultRequired)

	err = startBare(t, extension.WithTenantConfig(tenantcfg.Config{Enabled: true, Timeout: time.Minute}))
	require.ErrorContains(t, err, "timeout")
}

// Without tenant_config the broker runs on the stored limits, as before: the
// override routes answer 501 and GET shows the stored limits as effective.
func TestTenantConfigOff(t *testing.T) {
	e := start(t, false)
	assert.Nil(t, e.ext.TenantConfig())

	tid := e.tenant()

	m := e.do(http.MethodGet, e.base+"/v1/tenants/"+tid+"/limits", nil, http.StatusOK)
	assert.Equal(t, m["stored"], m["effective"])

	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override", map[string]any{"max_connections": 1}, http.StatusNotImplemented)
	e.do(http.MethodDelete, e.base+"/v1/tenants/"+tid+"/limits/override", nil, http.StatusNotImplemented)
}

// An override set through the REST API is kept in vault and enforced at the
// next CONNECT; removing it gives the stored limit back.
func TestLimitsOverrideThroughVault(t *testing.T) {
	e := startWithVault(t)
	require.NotNil(t, e.ext.TenantConfig())

	tid := e.tenant()
	d := e.device(tid)

	_, err := e.connect(d, "dev-1")
	require.NoError(t, err)

	_, err = e.connect(d, "dev-2")
	require.NoError(t, err, "no stored connection limit")

	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override", map[string]any{"max_connections": -1}, http.StatusBadRequest)
	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override", map[string]any{"max_session_expiry": "10ms"}, http.StatusBadRequest)

	m := e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override", map[string]any{"max_connections": 2}, http.StatusOK)
	assert.Equal(t, map[string]any{"max_connections": float64(2)}, m["override"])
	assert.InDelta(t, 2, m["effective"].(map[string]any)["max_connections"], 0)
	assert.NotContains(t, m["stored"], "max_connections")

	// Two are connected: a third is over the override.
	_, err = e.connect(d, "dev-3")
	require.Error(t, err, "the override is enforced at CONNECT")

	// It lives in vault, as the tenant's override of tether.limits.
	ov, err := e.vault.Overrides().Resolve(tenantScope(t.Context()), tenantcfg.KeyLimits, "tether-test")
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"max_connections": float64(2)}, ov)

	got := e.do(http.MethodGet, e.base+"/v1/tenants/"+tid+"/limits", nil, http.StatusOK)
	assert.InDelta(t, 2, got["effective"].(map[string]any)["max_connections"], 0)

	// The tenant record keeps its own limits.
	rec := e.do(http.MethodGet, e.base+"/v1/tenants/"+tid, nil, http.StatusOK)
	assert.NotContains(t, rec["limits"], "max_connections")

	e.do(http.MethodDelete, e.base+"/v1/tenants/"+tid+"/limits/override", nil, http.StatusNoContent)

	_, err = e.connect(d, "dev-3")
	require.NoError(t, err, "the stored limit (none) is back")
}

// A PATCH of the tenant sends the broker a snapshot with the overrides on
// top, so it does not undo them for live connections.
func TestPatchKeepsTheOverride(t *testing.T) {
	e := startWithVault(t)

	tid := e.tenant()
	e.role(tid, "sensor", []string{"up"}, nil)
	d := e.device(tid, "sensor")

	m := e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override",
		map[string]any{"messages_per_second": 0.001, "burst": 1}, http.StatusOK)
	assert.InDelta(t, 1, m["override"].(map[string]any)["burst"], 0)

	c := e.connectDevice5(d.username, d.password, "dev-1")

	e.do(http.MethodPatch, e.base+"/v1/tenants/"+tid, map[string]any{"name": "Renamed"}, http.StatusOK)

	// One publish fits the burst; the next is over the rate.
	assert.Equal(t, byte(0x97), publishUntilRefused(t, c))
}

// A change made in vault directly, past Tether, reaches a live connection
// through the refresh of the node's live tenants.
func TestVaultChangeReachesLiveConnections(t *testing.T) {
	e := startWithVault(t)

	tid := e.tenant()
	e.role(tid, "sensor", []string{"up"}, nil)
	d := e.device(tid, "sensor")

	c := e.connectDevice5(d.username, d.password, "dev-1")

	for i := range 5 {
		res, err := c.Publish(t.Context(), &paho.Publish{Topic: "up", QoS: 1, Payload: []byte(strconv.Itoa(i))})
		require.NoError(t, err)
		require.Equal(t, byte(0), res.ReasonCode, "no rate limit yet")
	}

	// An operator sets the override in vault's own dashboard.
	ctx := tenantScope(t.Context())
	mgr := e.vault.ConfigManager()

	_, err := mgr.Create(ctx, configmgr.CreateInput{Key: tenantcfg.KeyLimits, ValueType: "json", Value: map[string]any{}})
	require.NoError(t, err)

	_, err = mgr.SetOverride(ctx, tenantcfg.KeyLimits, testOrg, map[string]any{"messages_per_second": 0.001, "burst": 1})
	require.NoError(t, err)

	assert.Equal(t, byte(0x97), publishUntilRefused(t, c))
}

// In a cell, an override set through REST and one set in vault directly both
// reach a live connection as a tenant.updated event on the control bus.
func TestLimitsOverrideInACell(t *testing.T) {
	e := startWithVault(t, extension.WithCluster(externalCell(clustertest.Start(t, 1))))

	tid := e.tenant()
	e.role(tid, "sensor", []string{"up"}, nil)
	d := e.device(tid, "sensor")

	c := e.connectDevice5(d.username, d.password, "dev-1")

	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override",
		map[string]any{"messages_per_second": 0.001, "burst": 1}, http.StatusOK)

	assert.Equal(t, byte(0x97), publishUntilRefused(t, c))

	// Lifted again in vault: the refresh notices and sends it to the cell.
	_, err := e.vault.ConfigManager().SetOverride(tenantScope(t.Context()), tenantcfg.KeyLimits, testOrg,
		map[string]any{"messages_per_second": 0})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		res, perr := c.Publish(t.Context(), &paho.Publish{Topic: "up", QoS: 1, Payload: []byte("x")})

		return perr == nil && res.ReasonCode == 0
	}, waitTimeout, 50*time.Millisecond, "the lifted rate never reached the live connection")
}

// The cache the extension exposes serves another tenant's secret to nobody.
func TestTenantConfigSecretsAreIsolated(t *testing.T) {
	e := startWithVault(t)
	tid := e.tenant()

	other := e.do(http.MethodPost, e.base+"/v1/tenants", map[string]any{"app_id": testApp, "external_id": "aorg_2"}, http.StatusCreated)

	ctx := tenantScope(t.Context())
	_, err := e.vault.Secrets().Set(ctx, "tether.claimcheck.key", []byte("acme-secret"), "")
	require.NoError(t, err)

	cache := e.ext.TenantConfig()

	got, err := cache.Secret(t.Context(), tenantcfg.Tenant{ID: tid, AppID: testApp, ExternalID: testOrg}, "tether.claimcheck.key")
	require.NoError(t, err)
	assert.Equal(t, "acme-secret", string(got))

	_, err = cache.Secret(t.Context(), tenantcfg.Tenant{ID: other["id"].(string), AppID: testApp, ExternalID: "aorg_2"}, "tether.claimcheck.key")
	require.Error(t, err)
}

// publishUntilRefused publishes QoS 1 until the broker answers with a
// refusal, and returns its reason code.
func publishUntilRefused(t *testing.T, c *conn5) byte {
	t.Helper()

	var code byte

	require.Eventually(t, func() bool {
		res, err := c.Publish(t.Context(), &paho.Publish{Topic: "up", QoS: 1, Payload: []byte("x")})
		if res != nil && res.ReasonCode >= 0x80 {
			code = res.ReasonCode

			return true
		}

		require.NoError(t, err)

		return false
	}, waitTimeout, 20*time.Millisecond, "no publish was refused")

	return code
}

// tenantScope is ctx as vault's own dashboard would call it for the test
// tenant.
func tenantScope(ctx context.Context) context.Context {
	return vscope.WithScope(ctx, "tether-test", testOrg, "", "")
}

// newServer serves app's router for the test.
func newServer(t *testing.T, app forge.App) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(app.Router())
	t.Cleanup(srv.Close)

	return srv
}

// The dashboard's quotas.get shows the limits the broker enforces, the
// vault override on top of the stored ones, not the stored ones alone.
func TestQuotasShowTheOverride(t *testing.T) {
	e := startWithVault(t, extension.WithInsecureDashboard())
	tid := e.tenant()

	disp := dispatcher.New(nil)
	require.NoError(t, e.ext.RegisterContractContributor(disp, dashcontract.NewRegistry(), dashcontract.NewWardenRegistry()))

	quota := func() map[string]any {
		t.Helper()

		out, _, err := disp.Dispatch(t.Context(), dashcontract.Request{
			Envelope: "v1", Kind: dashcontract.KindQuery, Contributor: "tether", Intent: "quotas.get", IntentVersion: 1,
			Payload: json.RawMessage(`{"tenantId":"` + tid + `"}`),
		}, dashcontract.Principal{})
		require.NoError(t, err)

		var q map[string]any
		require.NoError(t, json.Unmarshal(out, &q))

		lim, _ := q["limits"].(map[string]any)

		return lim
	}

	assert.InDelta(t, 0, quota()["maxConnections"], 0, "no stored connection limit (0 is none)")

	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/limits/override", map[string]any{"max_connections": 2}, http.StatusOK)
	assert.InDelta(t, 2, quota()["maxConnections"], 0, "the override is what the broker enforces")

	e.do(http.MethodDelete, e.base+"/v1/tenants/"+tid+"/limits/override", nil, http.StatusNoContent)
	assert.InDelta(t, 0, quota()["maxConnections"], 0, "the stored limit (none) is back")
}
