package extension_test

import (
	"encoding/json"
	"testing"
	"time"

	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dashauth "github.com/xraph/forge/extensions/dashboard/auth"
	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"
	"github.com/xraph/forge/extensions/dashboard/contract/dispatcher"

	"github.com/muonoai/tether/extension"
)

// connectPersistent is env.connect with a persistent 3.1.1 session.
func connectPersistent(t *testing.T, e *env, d device, clientID string) *client {
	t.Helper()

	c := &client{msgs: make(chan [2]string, 16), lost: make(chan error, 1)}
	c.Client = pahov3.NewClient(pahov3.NewClientOptions().
		AddBroker("tcp://" + e.ext.Broker().Addr().String()).
		SetClientID(clientID).
		SetUsername(d.username).
		SetPassword(d.password).
		SetProtocolVersion(4).
		SetCleanSession(false).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetConnectTimeout(waitTimeout))

	tok := c.Connect()
	require.True(t, tok.WaitTimeout(waitTimeout), "connect timed out")
	require.NoError(t, tok.Error())

	t.Cleanup(func() { c.Disconnect(0) })

	return c
}

// In a cell the dashboard asks any node and sees the cell: node A, with no
// connection of its own, lists the subscription of a device on node B from
// the session store, counts B's connection in the tenant's quota and lists B
// among the nodes from B's load report, with each node's pins and address
// from its heartbeat.
func TestDashboardReadsTheWholeCell(t *testing.T) {
	s := newCellStores(t)
	cfgs := embeddedPair(t)

	// A is reserved for a tenant the test never uses, so the device's tenant
	// belongs on B, where it connects.
	cfgs[0].PinnedTenants = []string{"ttnt_big"}
	cfgs[1].Advertise = "n2.example:8883"
	envs := startCell(t,
		newCellApp(t, s, cfgs[0], extension.WithDashboardOperators()),
		newCellApp(t, s, cfgs[1], extension.WithDashboardOperators()))
	a, b := envs[0], envs[1]

	tid := a.tenant()
	a.role(tid, "sensor", []string{"t/%c"}, []string{"t/#"})

	// A persistent session: a clean one never writes its subscriptions to
	// the store, so another node cannot list them (see llm.txt).
	onB := connectPersistent(t, b, a.device(tid, "sensor"), "dev-b")
	onB.subscribe(t, "t/#")

	disp := dispatcher.New(nil)
	require.NoError(t, a.ext.RegisterContractContributor(disp, dashcontract.NewRegistry(), dashcontract.NewWardenRegistry()))

	operator := dashcontract.PrincipalFor(&dashauth.UserInfo{Subject: "admin-1"})

	query := func(intent string, params map[string]any) map[string]any {
		t.Helper()

		out, _, err := disp.Dispatch(t.Context(), dashcontract.Request{
			Envelope: "v1", Kind: dashcontract.KindQuery, Contributor: "tether", Intent: intent, IntentVersion: 1,
			Params: params,
		}, operator)
		require.NoError(t, err, intent)

		var m map[string]any
		require.NoError(t, json.Unmarshal(out, &m))

		return m
	}

	// Load reports arrive every interval (2 s by default) and the session's
	// subscriptions reach the store with its next write.
	const within = 3 * cellWait / 2

	require.Eventually(t, func() bool {
		items := query("subscriptions.list", map[string]any{"tenantId": tid})["items"].([]any)

		return len(items) == 1 && items[0].(map[string]any)["filter"] == "t/#" && items[0].(map[string]any)["connected"] == true
	}, within, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		return query("quotas.get", map[string]any{"tenantId": tid})["connections"] == float64(1)
	}, within, 50*time.Millisecond)

	require.Eventually(t, func() bool {
		list := query("nodes.list", map[string]any{})
		items := list["items"].([]any)

		if list["clustered"] != true || len(items) != 2 {
			return false
		}

		n1, n2 := items[0].(map[string]any), items[1].(map[string]any)

		return n1["nodeId"] == "n1" && n1["self"] == true && n1["connections"] == float64(0) &&
			n2["nodeId"] == "n2" && n2["self"] == false && n2["connections"] == float64(1) &&
			n2["advertise"] == "n2.example:8883"
	}, within, 50*time.Millisecond)

	nodes := query("nodes.list", map[string]any{})["items"].([]any)
	n1, n2 := nodes[0].(map[string]any), nodes[1].(map[string]any)
	assert.Equal(t, []any{"ttnt_big"}, n1["pinnedTenants"])
	assert.Equal(t, "", n1["advertise"])
	assert.Equal(t, []any{}, n2["pinnedTenants"])

	quota := query("quotas.get", map[string]any{"tenantId": tid})
	assert.Equal(t, "n1", quota["nodeId"])
	assert.Equal(t, float64(0), quota["sessions"], "sessions are counted per node, and A holds none")

	// A 3.1.1 device of the tenant that lands on A, which is reserved for
	// another, is served there and counted a stray.
	assert.Equal(t, "0", metricValue(t, a.app, extension.MetricPinStrays))

	_, err := a.connect(a.device(tid, "sensor"), "dev-a")
	require.NoError(t, err)
	assert.Equal(t, "1", metricValue(t, a.app, extension.MetricPinStrays))
	assert.Equal(t, "0", metricValue(t, a.app, extension.MetricPinRedirects))
}
