package api_test

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/api"
	"github.com/muonoai/tether/broker"
)

func TestCellsCRUD(t *testing.T) {
	e := newEnv(t)

	expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{"name": "East"}), http.StatusBadRequest)

	r := expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{
		"name": "east", "server_reference": "east.example.com:8883", "address": "10.0.0.1:8883",
	}), http.StatusCreated).json()
	assert.Equal(t, "east", r["name"])
	assert.Equal(t, "east.example.com:8883", r["server_reference"])

	expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{"name": "east"}), http.StatusConflict)
	expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{"name": "west"}), http.StatusCreated)

	got := expect(t, e.do(http.MethodGet, "/tether/v1/cells/east", nil), http.StatusOK).json()
	assert.Equal(t, "10.0.0.1:8883", got["address"])

	expect(t, e.do(http.MethodGet, "/tether/v1/cells/north", nil), http.StatusNotFound)

	upd := expect(t, e.do(http.MethodPatch, "/tether/v1/cells/east", map[string]any{"address": "10.0.0.2:8883"}), http.StatusOK).json()
	assert.Equal(t, "10.0.0.2:8883", upd["address"])
	assert.Equal(t, "east.example.com:8883", upd["server_reference"], "an absent field stays")

	all := expect(t, e.do(http.MethodGet, "/tether/v1/cells", nil), http.StatusOK).json()
	items := all["items"].([]any)
	require.Len(t, items, 2)
	assert.Equal(t, "east", items[0].(map[string]any)["name"])

	expect(t, e.do(http.MethodDelete, "/tether/v1/cells/west", nil), http.StatusNoContent)
	expect(t, e.do(http.MethodDelete, "/tether/v1/cells/west", nil), http.StatusNotFound)
}

// A tenant is created in a cell, moved to another, and a cell with tenants
// cannot be deleted.
func TestPlaceTenant(t *testing.T) {
	e := newEnv(t)

	for _, name := range []string{"east", "west"} {
		expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{"name": name}), http.StatusCreated)
	}

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants", map[string]any{
		"app_id": testApp, "external_id": "nowhere", "cell": "north",
	}), http.StatusBadRequest)

	r := expect(t, e.do(http.MethodPost, "/tether/v1/tenants", map[string]any{
		"app_id": testApp, "external_id": "acme", "cell": "east", "hostname": "Acme.MQTT.example.com",
	}), http.StatusCreated).json()
	tid := r["id"].(string)
	assert.Equal(t, "east", r["cell"])
	assert.Equal(t, "acme.mqtt.example.com", r["hostname"])

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants", map[string]any{
		"app_id": testApp, "external_id": "dup", "hostname": "acme.mqtt.example.com",
	}), http.StatusConflict)

	expect(t, e.do(http.MethodDelete, "/tether/v1/cells/east", nil), http.StatusConflict)

	in := expect(t, e.do(http.MethodGet, "/tether/v1/cells/east/tenants", nil), http.StatusOK).json()
	require.Len(t, in["items"], 1)

	expect(t, e.do(http.MethodPut, "/tether/v1/tenants/"+tid+"/cell", map[string]any{"cell": "north"}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPut, "/tether/v1/tenants/ttnt_01h455vb4pex5vsknk084sn02q/cell", map[string]any{"cell": "west"}),
		http.StatusNotFound)

	moved := expect(t, e.do(http.MethodPut, "/tether/v1/tenants/"+tid+"/cell", map[string]any{"cell": "west"}), http.StatusOK).json()
	assert.Equal(t, "west", moved["cell"])

	expect(t, e.do(http.MethodDelete, "/tether/v1/cells/east", nil), http.StatusNoContent)
	expect(t, e.do(http.MethodGet, "/tether/v1/cells/east/tenants", nil), http.StatusNotFound)

	host := expect(t, e.do(http.MethodPatch, "/tether/v1/tenants/"+tid, map[string]any{"hostname": ""}), http.StatusOK).json()
	assert.NotContains(t, host, "hostname", "a cleared hostname is left out")
}

// Without Services.Cells none of the cell routes exist.
func TestCellRoutesNeedTheCellService(t *testing.T) {
	e := newEnvWith(t, func(s *api.Services) { s.Cells = nil })

	expect(t, e.do(http.MethodGet, "/tether/v1/cells", nil), http.StatusNotFound)
}

// An HTTP publish for a tenant that lives in another cell is 421: its
// subscribers read that cell's log, not this one's.
func TestPublishInAnotherCellIsMisdirected(t *testing.T) {
	e := newEnvWith(t, func(s *api.Services) {
		cfg := broker.DefaultConfig()
		cfg.TCPAddress = "127.0.0.1:0"

		b, err := broker.New(cfg, broker.Deps{
			Auth: s.Auth, Perms: s.Perms, Limits: s.Limits,
			Placement: &broker.Placement{Cell: "west", DefaultCell: "east"},
		})
		require.NoError(t, err)
		require.NoError(t, b.Start(t.Context()))
		t.Cleanup(func() { _ = b.Stop(context.Background()) })

		s.Broker = b
	})

	tid := e.createTenant("aorg_1", nil)
	d := e.provision(tid, "pump", nil)
	e.grant(tid, "aorg_1", d, "up", []string{"up/#"}, nil)

	r := expect(t, e.publish(d.username, d.password, map[string]any{"topic": "up/x", "payload": b64("1")}),
		http.StatusMisdirectedRequest)
	assert.Contains(t, string(r.body), "east")
}

// placementEnv is an env whose broker is a node of cell, with east the
// default cell, and both cells registered.
func placementEnv(t *testing.T, cellName string) *env {
	t.Helper()

	e := newEnvWith(t, func(s *api.Services) {
		cfg := broker.DefaultConfig()
		cfg.TCPAddress = "127.0.0.1:0"

		b, err := broker.New(cfg, broker.Deps{
			Auth: s.Auth, Perms: s.Perms, Limits: s.Limits,
			Placement: &broker.Placement{Cell: cellName, DefaultCell: "east"},
		})
		require.NoError(t, err)
		require.NoError(t, b.Start(t.Context()))
		t.Cleanup(func() { _ = b.Stop(context.Background()) })

		s.Broker = b
	})

	for _, name := range []string{"east", "west"} {
		expect(t, e.do(http.MethodPost, "/tether/v1/cells", map[string]any{"name": name}), http.StatusCreated)
	}

	return e
}

// The old cell's half of a move: release refuses while the tenant lives
// here, and once it has moved drops its retained messages and hands them
// back.
func TestReleaseTenantRoute(t *testing.T) {
	e := placementEnv(t, "east")

	tid := e.createTenant("aorg_1", nil)
	d := e.provision(tid, "pump", nil)
	e.grant(tid, "aorg_1", d, "up", []string{"up/#"}, nil)

	expect(t, e.publish(d.username, d.password, map[string]any{"topic": "up/a", "payload": b64("1"), "retain": true}), http.StatusOK)

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants/"+tid+"/release", nil), http.StatusConflict)

	expect(t, e.do(http.MethodPut, "/tether/v1/tenants/"+tid+"/cell", map[string]any{"cell": "west"}), http.StatusOK)

	rel := expect(t, e.do(http.MethodPost, "/tether/v1/tenants/"+tid+"/release", nil), http.StatusOK).json()
	assert.Equal(t, []any{map[string]any{"topic": "up/a", "payload": b64("1"), "qos": float64(0)}}, rel["retained"])
	assert.NotContains(t, rel, "error")

	retained := expect(t, e.do(http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", nil), http.StatusOK).json()
	assert.Empty(t, retained["items"])

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants/"+tid+"/retained/import",
		map[string]any{"messages": rel["retained"]}), http.StatusConflict)

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants/ttnt_01h455vb4pex5vsknk084sn02q/release", nil), http.StatusNotFound)
}

// The new cell's half: an import retains what the release handed back.
func TestImportRetainedRoute(t *testing.T) {
	e := placementEnv(t, "west")

	r := expect(t, e.do(http.MethodPost, "/tether/v1/tenants", map[string]any{
		"app_id": testApp, "external_id": "aorg_1", "cell": "west",
	}), http.StatusCreated).json()
	tid := r["id"].(string)

	got := expect(t, e.do(http.MethodPost, "/tether/v1/tenants/"+tid+"/retained/import", map[string]any{
		"messages": []any{map[string]any{"topic": "up/a", "payload": b64("1"), "qos": 1}},
	}), http.StatusOK).json()
	assert.Equal(t, float64(1), got["imported"])

	retained := expect(t, e.do(http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", nil), http.StatusOK).json()
	require.Len(t, retained["items"], 1)

	expect(t, e.do(http.MethodPost, "/tether/v1/tenants/"+tid+"/release", nil), http.StatusConflict)
}

// GET /v1/placement names the cell of the node that answers, so a tool can
// check where it is before it releases anything; without placement it says
// so.
func TestPlacementRoute(t *testing.T) {
	e := placementEnv(t, "west")

	got := expect(t, e.do(http.MethodGet, "/tether/v1/placement", nil), http.StatusOK).json()
	assert.Equal(t, map[string]any{"enabled": true, "cell": "west", "default_cell": "east"}, got)

	got = expect(t, newEnv(t).do(http.MethodGet, "/tether/v1/placement", nil), http.StatusOK).json()
	assert.Equal(t, map[string]any{"enabled": false}, got)
}
