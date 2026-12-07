package api_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/api"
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
