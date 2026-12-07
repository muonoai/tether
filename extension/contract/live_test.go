package contract

import (
	"bytes"
	"encoding/base64"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"
)

// unknownTenant is a well-formed tenant ID no tenant has.
const unknownTenant = "ttnt_01h2xcejqtf2nbrexx3vqjhp41"

// subscribe subscribes c to filter at qos and waits for the SUBACK.
func (m *mqttClient) subscribe(t *testing.T, filter string, qos byte) {
	t.Helper()

	tok := m.Subscribe(filter, qos, nil)
	require.True(t, tok.WaitTimeout(waitTimeout), "subscribe timed out")
	require.NoError(t, tok.Error())
}

// readerDevice provisions a device in the tenant holding a role that may
// subscribe to filters.
func (h *harness) readerDevice(tenantID, name string, filters ...string) map[string]any {
	h.t.Helper()

	h.mustCommand("roles.create", map[string]any{"tenantId": tenantID, "slug": "reader-" + name, "subscribe": filters})

	return h.mustCommand("devices.provision", map[string]any{
		"tenantId": tenantID, "name": name, "roles": []string{"reader-" + name},
	})
}

func TestSubscriptionsList(t *testing.T) {
	h := newHarness(t, true)
	a := h.createTenant("acme")
	b := h.createTenant("beta")

	assert.Equal(t, []any{}, h.mustQuery("subscriptions.list", map[string]any{"tenantId": a})["items"])

	dev := h.connect(h.readerDevice(a, "a1", "cmd/#", "up/+"), "dev-a")
	dev.subscribe(t, "up/+", 0)
	dev.subscribe(t, "cmd/#", 1)

	h.connect(h.readerDevice(b, "b1", "cmd/#"), "dev-a").subscribe(t, "cmd/#", 1)

	items := h.mustQuery("subscriptions.list", map[string]any{"tenantId": a})["items"].([]any)
	require.Len(t, items, 2)

	// Sorted by filter; every option is on the wire, the identifier only
	// when the client set one.
	assert.Equal(t, map[string]any{
		"clientId": "dev-a", "filter": "cmd/#", "qos": float64(1),
		"noLocal": false, "retainAsPublished": false, "retainHandling": float64(0), "connected": true,
	}, items[0])
	assert.Equal(t, "up/+", items[1].(map[string]any)["filter"])
	assert.Equal(t, float64(0), items[1].(map[string]any)["qos"])

	// clientId narrows the list to one session.
	assert.Len(t, h.mustQuery("subscriptions.list", map[string]any{"tenantId": a, "clientId": "dev-a"})["items"], 2)
	assert.Equal(t, []any{}, h.mustQuery("subscriptions.list", map[string]any{"tenantId": a, "clientId": "other"})["items"])

	// The other tenant's same client ID and filter are its own.
	other := h.mustQuery("subscriptions.list", map[string]any{"tenantId": b})["items"].([]any)
	require.Len(t, other, 1)
	assert.Equal(t, "cmd/#", other[0].(map[string]any)["filter"])

	// A kept session's subscriptions stay listed, not connected.
	h.mustCommand("clients.kick", map[string]any{"tenantId": a, "clientId": "dev-a"})
	require.Eventually(t, func() bool {
		items := h.mustQuery("subscriptions.list", map[string]any{"tenantId": a})["items"].([]any)

		return len(items) == 2 && items[0].(map[string]any)["connected"] == false
	}, waitTimeout, 10*time.Millisecond)

	_, err := h.query("subscriptions.list", map[string]any{"tenantId": unknownTenant})
	requireCode(t, dashcontract.CodeNotFound, err)

	_, err = h.query("subscriptions.list", map[string]any{"tenantId": "nope"})
	requireCode(t, dashcontract.CodeBadRequest, err)
}

func TestRetainedGet(t *testing.T) {
	h := newHarness(t, true)
	a := h.createTenant("acme")
	b := h.createTenant("beta")

	require.NoError(t, h.svc.Broker.Publish(t.Context(), a, "s/1", []byte("21.5"), 1, true))

	got := h.mustQuery("retained.get", map[string]any{"tenantId": a, "topic": "s/1"})
	assert.Equal(t, map[string]any{
		"topic": "s/1", "qos": float64(1), "size": float64(4),
		"payload": base64.StdEncoding.EncodeToString([]byte("21.5")), "truncated": false,
	}, got)

	// A payload past the preview is cut, and says so.
	big := bytes.Repeat([]byte{0xab}, retainedPreviewBytes+100)
	require.NoError(t, h.svc.Broker.Publish(t.Context(), a, "s/big", big, 0, true))

	got = h.mustQuery("retained.get", map[string]any{"tenantId": a, "topic": "s/big"})
	assert.Equal(t, float64(len(big)), got["size"])
	assert.Equal(t, true, got["truncated"])

	head, err := base64.StdEncoding.DecodeString(got["payload"].(string))
	require.NoError(t, err)
	assert.Equal(t, big[:retainedPreviewBytes], head)

	_, err = h.query("retained.get", map[string]any{"tenantId": b, "topic": "s/1"})
	requireCode(t, dashcontract.CodeNotFound, err)

	_, err = h.query("retained.get", map[string]any{"tenantId": a, "topic": "s/none"})
	requireCode(t, dashcontract.CodeNotFound, err)

	for _, topic := range []string{"s/#", "$SYS/x"} {
		_, err = h.query("retained.get", map[string]any{"tenantId": a, "topic": topic})
		requireCode(t, dashcontract.CodeBadRequest, err)
	}

	_, err = h.query("retained.get", map[string]any{"tenantId": a})
	requireCode(t, dashcontract.CodeBadRequest, err)

	// retained.delete makes retained.get stale.
	h.mustCommand("retained.delete", map[string]any{"tenantId": a, "topic": "s/1"})

	_, err = h.query("retained.get", map[string]any{"tenantId": a, "topic": "s/1"})
	requireCode(t, dashcontract.CodeNotFound, err)
}

func TestQuotasGet(t *testing.T) {
	h := newHarness(t, true)

	limited := h.mustCommand("tenants.create", map[string]any{
		"appId": testApp, "externalId": "acme", "name": "Acme",
		"limits": map[string]any{
			"maxConnections": 5, "messagesPerSecond": 2.5, "maxSessions": 3, "maxSessionExpirySeconds": 60,
		},
	})["id"].(string)

	h.connect(h.provision(limited, "a1"), "dev-a")

	q := h.mustQuery("quotas.get", map[string]any{"tenantId": limited})
	assert.Equal(t, map[string]any{
		"tenantId": limited,
		"nodeId":   "single",
		"limits": map[string]any{
			"maxConnections": float64(5), "messagesPerSecond": 2.5, "burst": float64(0),
			"maxSessionExpirySeconds": float64(60), "maxSessions": float64(3), "claimThreshold": float64(0),
		},
		"burst":                float64(3),
		"sessionExpirySeconds": float64(60),
		"connections":          float64(1),
		"sessions":             float64(1),
		"messagesInPerSec":     float64(0),
		"share":                float64(1),
	}, q)

	// With no limits the broker's own cap and no burst apply.
	open := h.createTenant("beta")
	q = h.mustQuery("quotas.get", map[string]any{"tenantId": open})
	assert.Equal(t, float64(0), q["burst"])
	assert.Equal(t, float64(7*24*3600), q["sessionExpirySeconds"])
	assert.Equal(t, float64(0), q["connections"])

	// tenants.update with limits is how a quota is set.
	h.mustCommand("tenants.update", map[string]any{
		"tenantId": open, "limits": map[string]any{"messagesPerSecond": 10, "burst": 4},
	})
	q = h.mustQuery("quotas.get", map[string]any{"tenantId": open})
	assert.Equal(t, float64(4), q["burst"])
	assert.Equal(t, float64(10), q["limits"].(map[string]any)["messagesPerSecond"])

	_, err := h.query("quotas.get", map[string]any{"tenantId": unknownTenant})
	requireCode(t, dashcontract.CodeNotFound, err)
}

func TestNodesList(t *testing.T) {
	h := newHarness(t, true)
	a := h.createTenant("acme")
	h.connect(h.provision(a, "a1"), "dev-a")

	list := h.mustQuery("nodes.list", map[string]any{})
	assert.Equal(t, false, list["clustered"])

	items := list["items"].([]any)
	require.Len(t, items, 1)

	n := items[0].(map[string]any)
	assert.Equal(t, "single", n["nodeId"])
	assert.Equal(t, true, n["self"])
	assert.Equal(t, float64(1), n["connections"])
	assert.NotEmpty(t, n["startedAt"])
	assert.NotEmpty(t, n["at"])
	assert.Equal(t, []any{}, n["pinnedTenants"], "never null")
	assert.Equal(t, "", n["advertise"])

	for _, k := range []string{"messagesIn", "messagesOut", "bytesIn", "bytesOut", "connectionSeconds"} {
		assert.Contains(t, n, k)
	}

	assert.Equal(t, []string{"bytesInPerSec", "bytesOutPerSec", "messagesInPerSec", "messagesOutPerSec"}, keys(n["rates"]))
}

// rates.get is polled: the numbers move once the broker's load loop has two
// samples with traffic between them (one load interval, 2 s by default).
func TestRatesGet(t *testing.T) {
	h := newHarness(t, true)
	a := h.createTenant("acme")
	b := h.createTenant("beta")

	cell := h.mustQuery("rates.get", map[string]any{})
	assert.Equal(t, "cell", cell["scope"])
	assert.NotContains(t, cell, "tenantId")
	assert.NotEmpty(t, cell["at"])

	one := h.mustQuery("rates.get", map[string]any{"tenantId": a})
	assert.Equal(t, "tenant", one["scope"])
	assert.Equal(t, a, one["tenantId"])

	_, err := h.query("rates.get", map[string]any{"tenantId": unknownTenant})
	requireCode(t, dashcontract.CodeNotFound, err)

	// Publish into a until the rate shows, then stop.
	stop := make(chan struct{})

	var wg sync.WaitGroup

	wg.Go(func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()

		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				_ = h.svc.Broker.DevicePublish(t.Context(), a, "up/1", []byte("x"), 0, false)
			}
		}
	})

	defer func() {
		close(stop)
		wg.Wait()
	}()

	require.Eventually(t, func() bool {
		r := h.mustQuery("rates.get", map[string]any{"tenantId": a})

		return r["messagesInPerSec"].(float64) > 0
	}, 3*waitTimeout, 50*time.Millisecond)

	// The cell total counts it; the other tenant does not.
	cell = h.mustQuery("rates.get", map[string]any{})
	assert.Positive(t, cell["messagesInPerSec"].(float64))
	assert.Equal(t, float64(0), h.mustQuery("rates.get", map[string]any{"tenantId": b})["messagesInPerSec"])
}

// keys returns the sorted keys of a JSON object.
func keys(v any) []string {
	m, _ := v.(map[string]any)

	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}

	slices.Sort(out)

	return out
}
