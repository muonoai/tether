package contract

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"

	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/broker"
)

// inCell makes the harness's broker a node of cell, with east the default.
func inCell(cell string) func(*broker.Deps) {
	return func(d *broker.Deps) {
		d.Placement = &broker.Placement{Cell: cell, DefaultCell: "east"}
	}
}

// The cells view, as an operator on a node of east: the registry with this
// node's cell and the default one marked, the tenants of each cell, a tenant
// created in a cell with a hostname, a cell that holds a tenant refusing to
// go, and tenants.place disconnecting the tenant's clients here as it moves
// to west. Every command is audited.
func TestCellsView(t *testing.T) {
	h := newHarnessWith(t, true, Deps{Operators: true}, inCell("east"))
	spy := &auditSpy{}
	h.svc.Audit = spy

	empty := h.mustQuery("cells.list", map[string]any{})
	assert.Equal(t, map[string]any{"enabled": true, "cell": "east", "defaultCell": "east"}, empty["placement"])
	assert.Equal(t, []any{}, empty["items"])

	east := h.mustCommand("cells.create", map[string]any{"name": "east", "serverReference": "east.example.com:8883"})
	assert.Equal(t, "east", east["name"])
	assert.Equal(t, true, east["self"])
	assert.Equal(t, true, east["default"])

	h.mustCommand("cells.create", map[string]any{"name": "west"})

	_, err := h.command("cells.create", map[string]any{"name": "East"})
	requireCode(t, dashcontract.CodeBadRequest, err)

	_, err = h.command("cells.create", map[string]any{"name": "west"})
	requireCode(t, dashcontract.CodeConflict, err)

	west := h.mustCommand("cells.update", map[string]any{"name": "west", "address": "10.0.0.2:8883"})
	assert.Equal(t, "10.0.0.2:8883", west["address"])
	assert.NotContains(t, west, "serverReference")

	_, err = h.command("cells.update", map[string]any{"name": "north", "address": "x:1"})
	requireCode(t, dashcontract.CodeNotFound, err)

	list := h.mustQuery("cells.list", map[string]any{})
	items := list["items"].([]any)
	require.Len(t, items, 2)
	assert.Equal(t, "east", items[0].(map[string]any)["name"])
	assert.Equal(t, "east.example.com:8883", items[0].(map[string]any)["serverReference"])
	assert.Equal(t, false, items[1].(map[string]any)["self"])
	assert.Equal(t, false, items[1].(map[string]any)["default"])

	tn := h.mustCommand("tenants.create", map[string]any{
		"appId": testApp, "externalId": "acme", "cell": "east", "hostname": "Acme.MQTT.example.com",
	})
	tid := tn["id"].(string)
	assert.Equal(t, "east", tn["cell"])
	assert.Equal(t, "acme.mqtt.example.com", tn["hostname"])

	_, err = h.command("tenants.create", map[string]any{"appId": testApp, "externalId": "lost", "cell": "north"})
	requireCode(t, dashcontract.CodeBadRequest, err)

	got := h.mustQuery("tenants.get", map[string]any{"tenantId": tid})
	assert.Equal(t, "east", got["cell"])

	cleared := h.mustCommand("tenants.update", map[string]any{"tenantId": tid, "hostname": ""})
	assert.NotContains(t, cleared, "hostname")
	assert.Equal(t, "east", cleared["cell"], "tenants.update does not move a tenant")

	inEast := h.mustQuery("cells.tenants", map[string]any{"name": "east"})
	require.Len(t, inEast["items"], 1)
	assert.Equal(t, float64(100), inEast["limit"])
	assert.Equal(t, []any{}, h.mustQuery("cells.tenants", map[string]any{"name": "west"})["items"])

	_, err = h.query("cells.tenants", map[string]any{"name": "north"})
	requireCode(t, dashcontract.CodeNotFound, err)

	_, err = h.query("cells.tenants", map[string]any{})
	requireCode(t, dashcontract.CodeBadRequest, err)

	_, err = h.command("cells.delete", map[string]any{"name": "east"})
	requireCode(t, dashcontract.CodeConflict, err)

	h.createRole("acme", "reader")
	client := h.connect(h.provision(tid, "d1"), "dev-1")

	_, err = h.command("tenants.place", map[string]any{"tenantId": tid, "cell": "north"})
	requireCode(t, dashcontract.CodeBadRequest, err)

	_, err = h.command("tenants.place", map[string]any{"tenantId": tid})
	requireCode(t, dashcontract.CodeBadRequest, err)

	placed := h.mustCommand("tenants.place", map[string]any{"tenantId": tid, "cell": "west"})
	assert.Equal(t, "west", placed["cell"])

	select {
	case <-client.lost:
	case <-time.After(waitTimeout):
		t.Fatal("tenants.place did not disconnect the tenant's client in the cell it left")
	}

	assert.Equal(t, []any{}, h.mustQuery("cells.tenants", map[string]any{"name": "east"})["items"])
	require.Len(t, h.mustQuery("cells.tenants", map[string]any{"name": "west"})["items"], 1)

	h.mustCommand("cells.delete", map[string]any{"name": "east"})

	_, err = h.command("cells.delete", map[string]any{"name": "east"})
	requireCode(t, dashcontract.CodeNotFound, err)

	place := spy.of(audit.ActionTenantPlace)
	require.Len(t, place, 3, "the two refused places are recorded as failures")
	assert.Equal(t, audit.OutcomeFailure, place[0].Outcome)

	last := place[2]
	assert.Equal(t, audit.OutcomeSuccess, last.Outcome)
	assert.Equal(t, "admin-1", last.Actor)
	assert.Equal(t, tid, last.TenantID)
	assert.Equal(t, "west", last.Meta["cell"])

	assert.Len(t, spy.of(audit.ActionCellCreate), 4)
	assert.Len(t, spy.of(audit.ActionCellUpdate), 2)
	assert.Len(t, spy.of(audit.ActionCellDelete), 3)
	assert.Equal(t, "west", spy.of(audit.ActionCellUpdate)[0].Meta[audit.MetaTarget])
}

// Without placement the registry still answers, with placement off and no
// cell marked as this node's.
func TestCellsListWithoutPlacement(t *testing.T) {
	h := newHarness(t, true)

	h.mustCommand("cells.create", map[string]any{"name": "east"})

	list := h.mustQuery("cells.list", map[string]any{})
	assert.Equal(t, map[string]any{"enabled": false}, list["placement"])

	items := list["items"].([]any)
	require.Len(t, items, 1)
	assert.Equal(t, false, items[0].(map[string]any)["self"])
	assert.Equal(t, false, items[0].(map[string]any)["default"])

	tid := h.createTenant("acme")

	_, err := h.command("tenants.release", map[string]any{"tenantId": tid, "cell": "east"})
	requireCode(t, dashcontract.CodeConflict, err)
}

// A tenant user is refused every cell intent, its own tenant's place
// included: where tenants live is the operators' call.
func TestCellsAreForOperators(t *testing.T) {
	h := newHarnessWith(t, true, Deps{}, inCell("east"))
	f := newScopedFixture(t, h)
	h.asAcmeMember()

	for _, in := range []struct {
		kind dashcontract.Kind
		name string
		args map[string]any
	}{
		{dashcontract.KindQuery, "cells.list", map[string]any{}},
		{dashcontract.KindQuery, "cells.tenants", map[string]any{"name": "east"}},
		{dashcontract.KindCommand, "cells.create", map[string]any{"name": "north"}},
		{dashcontract.KindCommand, "cells.update", map[string]any{"name": "east", "address": "x:1"}},
		{dashcontract.KindCommand, "cells.delete", map[string]any{"name": "east"}},
		{dashcontract.KindCommand, "tenants.place", map[string]any{"tenantId": f.acme.ID.String(), "cell": "west"}},
		{dashcontract.KindCommand, "tenants.place", map[string]any{"cell": "west"}},
		{dashcontract.KindCommand, "tenants.release", map[string]any{"tenantId": f.acme.ID.String(), "cell": "east"}},
	} {
		_, err := h.dispatch(in.kind, in.name, in.args)
		assert.Equal(t, dashcontract.CodePermissionDenied, code(err), "%s: %v", in.name, err)
	}
}

// tenants.release on a node of east, after acme moved to west: refused for
// another cell than the node's, for a tenant that still lives in east and
// without a cell; then acme's session and retained messages are dropped
// here and the messages handed back for west, and a second release finds
// nothing left.
func TestTenantsRelease(t *testing.T) {
	h := newHarnessWith(t, true, Deps{Operators: true}, inCell("east"))
	spy := &auditSpy{}
	h.svc.Audit = spy

	h.mustCommand("cells.create", map[string]any{"name": "east"})
	h.mustCommand("cells.create", map[string]any{"name": "west"})

	acme := h.mustCommand("tenants.create", map[string]any{"appId": testApp, "externalId": "acme-moving", "cell": "east"})["id"].(string)
	beta := h.mustCommand("tenants.create", map[string]any{"appId": testApp, "externalId": "beta", "cell": "east"})["id"].(string)

	aid, bid := tenantKey(t, h, acme), tenantKey(t, h, beta)
	require.NoError(t, h.svc.Broker.Publish(t.Context(), aid, "sensors/t1", []byte("21"), 1, true))
	require.NoError(t, h.svc.Broker.Publish(t.Context(), bid, "sensors/t1", []byte("9"), 0, true))

	h.createRole("acme-moving", "reader")
	client := h.connect(h.provision(acme, "d1"), "dev-1")

	h.mustCommand("tenants.place", map[string]any{"tenantId": acme, "cell": "west"})

	select {
	case <-client.lost:
	case <-time.After(waitTimeout):
		t.Fatal("tenants.place did not disconnect the tenant's client")
	}

	_, err := h.command("tenants.release", map[string]any{"tenantId": acme, "cell": "west"})
	requireCode(t, dashcontract.CodeConflict, err)
	assert.Contains(t, err.Error(), "this node is in cell east")

	_, err = h.command("tenants.release", map[string]any{"tenantId": acme})
	requireCode(t, dashcontract.CodeBadRequest, err)

	_, err = h.command("tenants.release", map[string]any{"tenantId": beta, "cell": "east"})
	requireCode(t, dashcontract.CodeConflict, err)

	rel := h.mustCommand("tenants.release", map[string]any{"tenantId": acme, "cell": "east"})
	assert.Equal(t, acme, rel["tenantId"])
	assert.Equal(t, "east", rel["fromCell"])
	assert.Equal(t, "west", rel["toCell"])
	assert.Equal(t, float64(1), rel["sessions"])
	assert.NotContains(t, rel, "error")

	msgs := rel["messages"].([]any)
	require.Len(t, msgs, 1)
	assert.Equal(t, "sensors/t1", msgs[0].(map[string]any)["topic"])
	assert.Equal(t, "MjE=", msgs[0].(map[string]any)["payload"], "the payload as base64, as the import takes it")

	again := h.mustCommand("tenants.release", map[string]any{"tenantId": acme, "cell": "east"})
	assert.Equal(t, float64(0), again["sessions"])
	assert.Equal(t, []any{}, again["messages"])

	assert.Len(t, h.mustQuery("retained.list", map[string]any{"tenantId": beta})["items"], 1, "beta is untouched")

	ev := spy.of(audit.ActionTenantRelease)
	require.Len(t, ev, 5)
	assert.Equal(t, audit.OutcomeFailure, ev[0].Outcome)

	ok := ev[3]
	assert.Equal(t, audit.OutcomeSuccess, ok.Outcome)
	assert.Equal(t, acme, ok.TenantID)
	assert.Equal(t, "east", ok.Meta["cell"])
	assert.Equal(t, 1, ok.Meta["sessions"])
	assert.Equal(t, 1, ok.Meta["messages"])
}
