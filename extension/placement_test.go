package extension_test

import (
	"net"
	"net/http"
	"testing"
	"time"

	pahov3packets "github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/extension"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/store/memory"
)

// A node of cell west, with east the default. A tenant created without a
// cell goes to east, so its clients are turned away here; one placed in west
// connects, and when another cell's admin API moves it to east (a write to
// the shared store this node hears nothing about), the sweep disconnects it
// and its next CONNECT is refused.
func TestPlacementRedirectsAndSweeps(t *testing.T) {
	st := memory.New()
	ctx := t.Context()

	for _, c := range []*cell.Cell{{Name: "east", ServerReference: "east.example.com:8883"}, {Name: "west"}} {
		require.NoError(t, st.CreateCell(ctx, c))
	}

	e := startApp(t, newApp(t), false, extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithStore(st), extension.WithPlacement(placement.Config{
			Enabled: true, Cell: "west", DefaultCell: "east", SweepInterval: 50 * time.Millisecond,
		}))

	elsewhere := e.do(http.MethodPost, e.base+"/v1/tenants", map[string]any{"app_id": testApp, "external_id": "other"}, http.StatusCreated)
	assert.Equal(t, "east", elsewhere["cell"], "a tenant created without a cell goes to the default cell")

	tid := e.tenant()
	e.do(http.MethodPut, e.base+"/v1/tenants/"+tid+"/cell", map[string]any{"cell": "west"}, http.StatusOK)
	e.role(tid, "all", []string{"#"}, []string{"#"})
	d := e.device(tid, "all")

	c, err := e.connect(d, "dev-1")
	require.NoError(t, err)

	tn, err := st.GetTenant(ctx, mustTenantID(t, tid))
	require.NoError(t, err)

	tn.Cell = "east"
	require.NoError(t, st.UpdateTenant(ctx, tn))

	select {
	case <-c.lost:
	case <-time.After(waitTimeout):
		t.Fatal("the sweep did not disconnect the moved tenant's client")
	}

	_, err = e.connect(d, "dev-1")
	require.ErrorIs(t, err, pahov3packets.ErrorRefusedServerUnavailable,
		"the sweep evicted the cached tenant, so the CONNECT sees the move")
}

func TestPlacementConfigIsChecked(t *testing.T) {
	ext := extension.New(extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithPlacement(placement.Config{Enabled: true, Cell: "west"}))

	app := newApp(t)
	err := boot(t, app, ext.Keysmith(), ext.Warden(), ext)
	require.ErrorContains(t, err, "default_cell")
}

func mustTenantID(t *testing.T, raw string) id.TenantID {
	t.Helper()

	tid, err := id.ParseTenantID(raw)
	require.NoError(t, err)

	return tid
}

// placement.router.listen runs an SNI router beside the broker, and Stop
// closes it.
func TestPlacementRunsTheRouter(t *testing.T) {
	st := memory.New()
	require.NoError(t, st.CreateCell(t.Context(), &cell.Cell{Name: "east"}))

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	e := startApp(t, newApp(t), false, extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithStore(st), extension.WithPlacement(placement.Config{
			Enabled: true, Cell: "east", DefaultCell: "east",
			Router: placement.RouterConfig{Listen: addr, FallbackCell: "east"},
		}))

	c, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)
	require.NoError(t, c.Close())

	require.NoError(t, e.ext.Stop(t.Context()))

	_, err = (&net.Dialer{Timeout: time.Second}).DialContext(t.Context(), "tcp", addr)
	require.Error(t, err, "Stop closed the router")
}

func TestRouterNeedsPlacement(t *testing.T) {
	ext := extension.New(extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithPlacement(placement.Config{Router: placement.RouterConfig{Listen: "127.0.0.1:0"}}))

	err := boot(t, newApp(t), ext.Keysmith(), ext.Warden(), ext)
	require.ErrorContains(t, err, "router.listen needs placement.enabled")
}
