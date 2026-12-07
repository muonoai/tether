package broker

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	pahov3 "github.com/eclipse/paho.mqtt.golang"
	pahov3packets "github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/tenant"
)

// cellBook is a CellDirectory over a map the test fills once the brokers
// listen, so a cell's Server Reference can be a real address.
type cellBook struct {
	mu    sync.Mutex
	cells map[string]*cell.Cell
	asked int
}

func newCellBook() *cellBook { return &cellBook{cells: make(map[string]*cell.Cell)} }

func (c *cellBook) set(name, ref string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.cells[name] = &cell.Cell{Name: name, ServerReference: ref}
}

func (c *cellBook) Cell(_ context.Context, name string) (*cell.Cell, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.asked++

	got, ok := c.cells[name]
	if !ok {
		return nil, fmt.Errorf("cell %s: %w", name, tether.ErrNotFound)
	}

	cp := *got

	return &cp, nil
}

// recordingAudit keeps every event it is given.
type recordingAudit struct {
	mu     sync.Mutex
	events []audit.Event
}

func (r *recordingAudit) Emit(ev audit.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.events = append(r.events, ev)
}

func (r *recordingAudit) all() []audit.Event {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]audit.Event(nil), r.events...)
}

// countingMetrics counts AuthFailure reasons.
type countingMetrics struct {
	noMetrics

	mu      sync.Mutex
	reasons map[string]int
}

func (m *countingMetrics) AuthFailure(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.reasons == nil {
		m.reasons = make(map[string]int)
	}

	m.reasons[reason]++
}

func (m *countingMetrics) count(reason string) int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return m.reasons[reason]
}

// twoCells is a deployment of two cells, east and west, one broker each,
// with east the default cell. Both share the identities, as nodes of two
// cells share one control plane.
type twoCells struct {
	east, west *Broker
	book       *cellBook
	audit      *recordingAudit
	metrics    *countingMetrics
}

func startTwoCells(t *testing.T, ids map[string]*auth.Identity) *twoCells {
	t.Helper()

	tc := &twoCells{book: newCellBook(), audit: &recordingAudit{}, metrics: &countingMetrics{}}
	all := acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}
	rules := make(map[string]acl.Rules, len(ids))

	for user := range ids {
		rules[user] = all
	}

	start := func(name string, deps Deps) *Broker {
		deps.Auth = auth.NewStatic(ids)
		deps.Perms = fakePerms{rules: rules}
		deps.Logger = testLogger()
		deps.Placement = &Placement{Cell: name, DefaultCell: "east", Cells: tc.book}

		b, err := New(testConfig(), deps)
		require.NoError(t, err)
		require.NoError(t, b.Start(t.Context()))
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
			defer cancel()

			_ = b.Stop(ctx)
		})

		return b
	}

	tc.east = start("east", Deps{})
	tc.west = start("west", Deps{Audit: tc.audit, Metrics: tc.metrics})

	tc.book.set("east", tc.east.Addr().String())
	tc.book.set("west", tc.west.Addr().String())

	return tc
}

// placed returns an enabled tenant in cell (empty for none).
func placed(cellName string) *tenant.Tenant {
	tn := newTenant(tenant.Limits{})
	tn.Cell = cellName

	return tn
}

// A 5.0 client of an east tenant lands on west, is refused with 0x9C use
// another server and east's address as the Server Reference, follows it and
// connects there.
func TestWrongCellRedirectsAnMQTT5Client(t *testing.T) {
	tn := placed("east")
	tc := startTwoCells(t, map[string]*auth.Identity{"dev": ident(tn, "dev")})

	_, ca, err := connect5(t, tc.west.Addr().String(), "dev-1", "dev", true)
	require.Error(t, err)
	require.NotNil(t, ca)
	assert.Equal(t, packets.ErrUseAnotherServer.Code, ca.ReasonCode)
	require.NotNil(t, ca.Properties)
	assert.Equal(t, tc.east.Addr().String(), ca.Properties.ServerReference)

	c, ca, err := connect5(t, ca.Properties.ServerReference, "dev-1", "dev", true)
	require.NoError(t, err)
	assert.Equal(t, byte(0), ca.ReasonCode)
	assert.Equal(t, byte(0), publish5(t, c, "a/b", "x"))
	assert.Empty(t, ca.Properties.ServerReference, "a CONNACK that lets the client in names no other server")

	assert.Equal(t, 1, tc.metrics.count(AuthReasonWrongCell))

	var refused []audit.Event

	for _, ev := range tc.audit.all() {
		if ev.Action == audit.ActionAuthFailed {
			refused = append(refused, ev)
		}
	}

	require.Len(t, refused, 1)
	assert.Equal(t, tn.ID.String(), refused[0].TenantID)
	assert.Equal(t, AuthReasonWrongCell, refused[0].Reason)
	assert.Equal(t, int(packets.ErrUseAnotherServer.Code), refused[0].Meta["reason_code"])
}

// 3.1.1 has no redirect: a client on the wrong cell is told the server is
// unavailable (return code 3), and gets in on its own cell.
func TestWrongCellRefusesAnMQTT311Client(t *testing.T) {
	tn := placed("east")
	tc := startTwoCells(t, map[string]*auth.Identity{"dev": ident(tn, "dev")})

	_, err := connect311(t, tc.west.Addr().String(), "dev-1", "dev", nil)
	require.Error(t, err)

	require.ErrorIs(t, err, pahov3packets.ErrorRefusedServerUnavailable)

	c, err := connect311(t, tc.east.Addr().String(), "dev-1", "dev", nil)
	require.NoError(t, err)
	c.Disconnect(0)

	tc.book.mu.Lock()
	asked := tc.book.asked
	tc.book.mu.Unlock()
	assert.Zero(t, asked, "a 3.1.1 refusal has no reference to look up")
}

// A tenant with no cell lives in the default cell (east), and a cell that is
// not registered still gets the redirect, without a reference.
func TestDefaultCellAndUnregisteredCell(t *testing.T) {
	unplaced := placed("")
	north := placed("north")
	tc := startTwoCells(t, map[string]*auth.Identity{"u": ident(unplaced, "u"), "n": ident(north, "n")})

	_, ca, err := connect5(t, tc.west.Addr().String(), "u-1", "u", true)
	require.Error(t, err)
	assert.Equal(t, packets.ErrUseAnotherServer.Code, ca.ReasonCode)
	assert.Equal(t, tc.east.Addr().String(), ca.Properties.ServerReference)

	_, _, err = connect5(t, tc.east.Addr().String(), "u-1", "u", true)
	require.NoError(t, err)

	_, ca, err = connect5(t, tc.east.Addr().String(), "n-1", "n", true)
	require.Error(t, err)
	assert.Equal(t, packets.ErrUseAnotherServer.Code, ca.ReasonCode)
	assert.Empty(t, ca.Properties.ServerReference)
}

// A tenant that moves from east to west: its live 5.0 client on east gets
// DISCONNECT 0x9D server moved naming west, its 3.1.1 client is closed,
// and the tenant as the store now has it gets in on west.
func TestMoveDisconnectsWithServerMoved(t *testing.T) {
	tn := placed("east")
	moved := *tn
	moved.Cell = "west"
	moved.UpdatedAt = time.Now()
	tc := startTwoCells(t, map[string]*auth.Identity{"dev": ident(tn, "dev"), "after": ident(&moved, "after")})

	c5, _, err := connect5(t, tc.east.Addr().String(), "dev-5", "dev", true)
	require.NoError(t, err)

	lost := make(chan error, 1)
	c3 := connect311Lost(t, tc.east.Addr().String(), "dev-3", "dev", lost)

	tc.east.UpdateTenant(&moved)

	var d *paho.Disconnect
	select {
	case d = <-c5.disconnects:
	case <-time.After(waitTimeout):
		t.Fatal("the 5.0 client was not disconnected")
	}

	assert.Equal(t, packets.ErrServerMoved.Code, d.ReasonCode)
	require.NotNil(t, d.Properties)
	assert.Equal(t, tc.west.Addr().String(), d.Properties.ServerReference)

	select {
	case <-lost:
	case <-time.After(waitTimeout):
		t.Fatal("the 3.1.1 client was not disconnected")
	}

	assert.False(t, c3.IsConnectionOpen())

	_, _, err = connect5(t, tc.west.Addr().String(), "dev-5", "after", true)
	require.NoError(t, err)

	_, ca, err := connect5(t, tc.east.Addr().String(), "dev-6", "after", true)
	require.Error(t, err)
	assert.Equal(t, tc.west.Addr().String(), ca.Properties.ServerReference)
}

// EnforcePlacement is the sweep's half: it disconnects a moved tenant's
// clients on this node only, leaves a tenant that is home alone, and does
// nothing for an older snapshot.
func TestEnforcePlacement(t *testing.T) {
	tn := placed("east")
	other := placed("east")
	tc := startTwoCells(t, map[string]*auth.Identity{"dev": ident(tn, "dev"), "oth": ident(other, "oth")})

	c, _, err := connect5(t, tc.east.Addr().String(), "dev-1", "dev", true)
	require.NoError(t, err)

	o, _, err := connect5(t, tc.east.Addr().String(), "oth-1", "oth", true)
	require.NoError(t, err)

	assert.Zero(t, tc.east.EnforcePlacement(t.Context(), tn), "the tenant is home")
	assert.Zero(t, tc.east.EnforcePlacement(t.Context(), nil))
	requireConnected(t, c)

	moved := *tn
	moved.Cell = "west"

	assert.Zero(t, tc.west.EnforcePlacement(t.Context(), &moved), "nothing of it is on west")
	assert.Equal(t, 1, tc.east.EnforcePlacement(t.Context(), &moved))
	assert.Equal(t, packets.ErrServerMoved.Code, disconnectedWith(t, c))
	requireConnected(t, o)

	_, home := tc.east.HomeCell(&moved)
	assert.False(t, home)

	cell, home := tc.west.HomeCell(&moved)
	assert.True(t, home)
	assert.Equal(t, "west", cell)
}

// Without Placement every tenant is served, whatever its cell says.
func TestNoPlacementServesEveryCell(t *testing.T) {
	tn := placed("north")
	b := startBroker(t, map[string]*auth.Identity{"dev": ident(tn, "dev")}, map[string]acl.Rules{"dev": {Publish: []string{"#"}}})

	_, _, err := connect5(t, b.Addr().String(), "dev-1", "dev", true)
	require.NoError(t, err)

	cellName, home := b.HomeCell(tn)
	assert.True(t, home)
	assert.Empty(t, cellName)
	assert.Zero(t, b.EnforcePlacement(t.Context(), tn))
	assert.Empty(t, b.ServerReference(t.Context(), "north"))
}

func TestPlacementNeedsValidCells(t *testing.T) {
	deps := Deps{Auth: auth.NewStatic(nil), Perms: fakePerms{}}

	for _, p := range []*Placement{{Cell: "", DefaultCell: "east"}, {Cell: "east", DefaultCell: "East"}} {
		deps.Placement = p
		_, err := New(testConfig(), deps)
		require.ErrorIs(t, err, tether.ErrInvalidInput)
	}
}

// connect311Lost connects a 3.1.1 client that reports a lost connection on
// lost.
func connect311Lost(t *testing.T, addr, clientID, user string, lost chan<- error) pahov3.Client {
	t.Helper()

	opts := pahov3.NewClientOptions().AddBroker("tcp://" + addr).SetClientID(clientID).
		SetUsername(user).SetPassword("secret").SetAutoReconnect(false).SetConnectRetry(false).
		SetConnectionLostHandler(func(_ pahov3.Client, err error) {
			select {
			case lost <- err:
			default:
			}
		})

	c := pahov3.NewClient(opts)
	tok := c.Connect()
	require.True(t, tok.WaitTimeout(waitTimeout))
	require.NoError(t, tok.Error())
	t.Cleanup(func() { c.Disconnect(0) })

	return c
}
