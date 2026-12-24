package broker

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"

	mqtt "github.com/muonoai/tether/internal/mochi"

	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/tenant"
)

// AuthReasonWrongCell is the AuthFailure reason of a CONNECT refused because
// its tenant lives in another cell (CONNACK 0x9C use another server).
const AuthReasonWrongCell = "wrong_cell"

// referenceWait bounds a Server Reference lookup made for a redirect.
const referenceWait = 2 * time.Second

// Placement makes the broker one node of a deployment of several cells,
// where every tenant lives in exactly one cell (tenant.Tenant.Cell). A
// tenant's home is its Cell, or DefaultCell when it has none.
//
// A CONNECT of a tenant whose home is not Cell is refused at once, after
// the credentials and before anything else: an MQTT 5 client gets CONNACK
// 0x9C use another server with the home cell's Server Reference (when the
// cell is registered and has one), and a 3.1.1 client, which has no
// redirect, gets return code 0x03 server unavailable. A live connection of
// a tenant that moves away is disconnected with 0x9D server moved and the
// same reference (a 3.1.1 one is just closed): see UpdateTenant and
// EnforcePlacement.
//
// Deps.Placement nil is a deployment of one cell: every tenant is served.
type Placement struct {
	// Cell is this node's cell, the name its cluster.cell has in a cell.
	// Required.
	Cell string

	// DefaultCell is the home of a tenant with no cell. Required, and the
	// same on every node of every cell, or a tenant with no cell would be
	// served in two.
	DefaultCell string

	// Cells gives the Server Reference of a tenant's home. Nil, or a cell
	// it cannot find, sends the redirect without one. It is asked once per
	// redirected CONNECT, so answer from a cache.
	Cells CellDirectory
}

// CellDirectory looks up a registered cell by name. placement.Directory is
// one over a cell.Store, with a cache.
type CellDirectory interface {
	Cell(ctx context.Context, name string) (*cell.Cell, error)
}

// home is the cell tenant t lives in.
func (p *Placement) home(t *tenant.Tenant) string {
	if t.Cell != "" {
		return t.Cell
	}

	return p.DefaultCell
}

// elsewhere returns t's home cell and whether it is not this node's. False
// without placement.
func (b *Broker) elsewhere(t *tenant.Tenant) (string, bool) {
	p := b.deps.Placement
	if p == nil || t == nil {
		return "", false
	}

	home := p.home(t)

	return home, home != p.Cell
}

// HomeCell returns the cell tenant t lives in and whether it is this node's
// cell. Without Deps.Placement it is ("", true): one cell serves every
// tenant. The REST publish endpoint asks it, so an HTTP publish lands in
// the tenant's own cell or nowhere.
func (b *Broker) HomeCell(t *tenant.Tenant) (string, bool) {
	home, away := b.elsewhere(t)

	return home, !away
}

// NodeCell returns this node's cell (name) and the deployment's default
// cell, and false without Deps.Placement (one cell serves every tenant).
func (b *Broker) NodeCell() (name, defaultCell string, ok bool) {
	p := b.deps.Placement
	if p == nil {
		return "", "", false
	}

	return p.Cell, p.DefaultCell, true
}

// serverReference is the Server Reference of cell name, or "" when there is
// no directory, the cell is not registered or the lookup failed (logged at
// Warn: the client is still redirected, without a reference).
func (b *Broker) serverReference(ctx context.Context, name string) string {
	p := b.deps.Placement
	if p == nil || p.Cells == nil {
		return ""
	}

	ctx, cancel := context.WithTimeout(ctx, referenceWait)
	defer cancel()

	c, err := p.Cells.Cell(ctx, name)
	if err != nil {
		b.log.Warn("tether: no server reference for a redirect", slog.String("cell", name), slog.Any("error", err))

		return ""
	}

	return c.ServerReference
}

// ServerReference is the Server Reference a node sends a client of a tenant
// that lives in cell name: the registered cell's ServerReference, or ""
// when there is none. It is "" without Deps.Placement.
func (b *Broker) ServerReference(ctx context.Context, name string) string {
	return b.serverReference(ctx, name)
}

// redirectToCell refuses the CONNECT of a tenant that lives in cell home: 0x9C use
// another server with the cell's Server Reference on 5.0, server unavailable
// on 3.1.1.
func (h *hook) redirectToCell(ctx context.Context, cl *mqtt.Client, log *slog.Logger, home string) bool {
	ref := ""
	if cl.Properties.ProtocolVersion == 5 {
		ref = h.b.serverReference(ctx, home)
	}

	h.b.state.refuseTo(cl, packets.ErrUseAnotherServer, ref)
	h.b.deps.Metrics.AuthFailure(AuthReasonWrongCell)
	h.auditRefusal(cl, packets.ErrUseAnotherServer, AuthReasonWrongCell, "tenant lives in another cell")
	log.Info("tether: connection redirected to the tenant's cell", slog.String("cell", home),
		slog.String("server_reference", ref))

	return false
}

// EnforcePlacement applies tenant t's placement to this node's connections
// and nothing else: when t lives in another cell, every open connection of
// t here is disconnected with 0x9D server moved and the home cell's Server
// Reference (a 3.1.1 one is closed), and it returns how many. The
// connections take t as their tenant snapshot first, unless they hold a
// newer one, exactly as UpdateTenant applies it.
//
// It sends nothing to the rest of the cell: every node runs its own sweep
// (placement.Sweeper), the way the entitlement loop works, because a move
// made through another cell's admin API reaches this one only through the
// store. Without Deps.Placement, before Start and after Stop it does nothing.
func (b *Broker) EnforcePlacement(ctx context.Context, t *tenant.Tenant) int {
	if t == nil || t.ID.IsNil() {
		return 0
	}

	home, away := b.elsewhere(t)
	if !away {
		return 0
	}

	srv := b.running()
	if srv == nil {
		return 0
	}

	tenantID := t.ID.String()
	snap := *t

	var (
		ref  string
		once sync.Once
		wg   sync.WaitGroup
		n    int
	)

	b.changes.Add(1)

	for _, st := range b.state.match(func(st *clientState) bool { return st.tenantID == tenantID }) {
		if b.cluster == nil {
			st.tenant.Store(&snap)
		} else if !st.offerTenant(&snap) {
			continue
		}

		if st.cl.Closed() {
			continue
		}

		once.Do(func() { ref = b.serverReference(ctx, home) })

		n++

		wg.Go(func() { b.disconnectMoved(srv, st, ref) })
	}

	wg.Wait()

	if n > 0 {
		b.log.Info("tether: tenant moved to another cell, its clients here were disconnected",
			slog.String("tenant", tenantID), slog.String("cell", home), slog.Int("clients", n))
	}

	return n
}

// disconnectMoved disconnects st's client with 0x9D server moved, carrying
// ref as the DISCONNECT's Server Reference (OnPacketEncode adds it).
func (b *Broker) disconnectMoved(srv *mqtt.Server, st *clientState, ref string) {
	if ref != "" {
		st.serverRef.Store(&ref)
	}

	disconnect(srv, b.log, st.cl, st.nsID(), packets.ErrServerMoved)
}

// moveAway is applyTenant's part for a snapshot whose tenant lives in
// another cell: it disconnects st's client like EnforcePlacement, looking
// the reference up first. With async the lookup and the disconnect run in
// their own goroutine.
func (b *Broker) moveAway(srv *mqtt.Server, st *clientState, home string, async bool) {
	run := func() {
		ref := b.serverReference(context.Background(), home)
		b.disconnectMoved(srv, st, ref)
	}

	b.log.Info("tether: tenant moved to another cell, disconnecting", slog.String("client", st.nsID()),
		slog.String("tenant", st.tenantID), slog.String("cell", home))

	if async {
		go run()

		return
	}

	run()
}
