package placement

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/tenant"
)

// sweepPage is how many tenants of the node's cell one list call reads.
const sweepPage = 500

// Node is what the sweep needs of a broker. *broker.Broker is one.
type Node interface {
	// LiveTenants returns the tenants with an open connection here.
	LiveTenants() []string

	// EnforcePlacement disconnects t's clients here when t lives in
	// another cell, and returns how many.
	EnforcePlacement(ctx context.Context, t *tenant.Tenant) int
}

// TenantSource reads the control plane's tenants. store.Store is one.
type TenantSource interface {
	GetTenant(ctx context.Context, tenantID id.TenantID) (*tenant.Tenant, error)
	ListTenants(ctx context.Context, f tenant.ListFilter) ([]*tenant.Tenant, error)
}

// Sweeper checks, once per interval, that every tenant with a live
// connection on this node still lives in the node's cell, and hands a tenant
// that moved to Node.EnforcePlacement, which disconnects its clients with
// 0x9D server moved. A move made through a node of the same cell reaches
// every node at once over the control bus; a move made through another
// cell's admin API reaches this one only through the store, and the sweep
// is how. Every node runs its own.
//
// One sweep lists the tenants placed in the node's cell, a page of 500 at a
// time, and reads each live tenant missing from that list on its own: one
// that moved, or one with no cell (which lives in the default cell). On the
// default cell's nodes, then, a deployment that never placed its tenants
// pays one read per live tenant per sweep; place them (PUT
// /v1/tenants/:tenantId/cell) to avoid it.
type Sweeper struct {
	node     Node
	tenants  TenantSource
	cell     string
	interval time.Duration
	log      *slog.Logger

	// onMoved, when set, hears every tenant the sweep found moved, before
	// its clients are disconnected. The extension evicts the tenant
	// resolve cache with it, so the node's next CONNECT of the tenant is
	// redirected at once.
	onMoved func(id.TenantID)

	stop chan struct{}
	done chan struct{}
	once sync.Once
}

// SweeperOption configures a Sweeper.
type SweeperOption func(*Sweeper)

// WithOnMoved calls fn with every tenant the sweep finds in another cell.
func WithOnMoved(fn func(id.TenantID)) SweeperOption {
	return func(s *Sweeper) { s.onMoved = fn }
}

// WithLogger logs through l. Default discards.
func WithLogger(l *slog.Logger) SweeperOption {
	return func(s *Sweeper) { s.log = l }
}

// NewSweeper returns a sweeper for node, a node of cell, reading tenants
// from src every interval (DefaultSweepInterval when zero or less).
func NewSweeper(node Node, src TenantSource, cellName string, interval time.Duration, opts ...SweeperOption) *Sweeper {
	if interval <= 0 {
		interval = DefaultSweepInterval
	}

	s := &Sweeper{
		node: node, tenants: src, cell: cellName, interval: interval,
		log:  slog.New(slog.DiscardHandler),
		stop: make(chan struct{}), done: make(chan struct{}),
	}

	for _, opt := range opts {
		opt(s)
	}

	return s
}

// Start runs the sweep in the background until Stop.
func (s *Sweeper) Start() {
	go s.run()
}

// Stop ends the sweep and waits for a sweep in progress. Safe to call more
// than once, and before Start only if Start is never called after it.
func (s *Sweeper) Stop() {
	s.once.Do(func() { close(s.stop) })
	<-s.done
}

func (s *Sweeper) run() {
	defer close(s.done)

	tick := time.NewTicker(s.interval)
	defer tick.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go func() {
		select {
		case <-s.stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
		}

		if _, err := s.Sweep(ctx); err != nil && ctx.Err() == nil {
			s.log.Warn("tether: placement sweep failed", slog.Any("error", err))
		}
	}
}

// Sweep runs one sweep now and returns how many connections it
// disconnected. An error listing the cell's tenants ends it early and
// disconnects nobody, so an outage of the store never empties a cell; an
// error reading one tenant skips that tenant.
func (s *Sweeper) Sweep(ctx context.Context) (int, error) {
	live := s.node.LiveTenants()
	if len(live) == 0 {
		return 0, nil
	}

	mine, err := s.placedHere(ctx)
	if err != nil {
		return 0, err
	}

	n := 0

	for _, raw := range live {
		if _, ok := mine[raw]; ok {
			continue
		}

		tid, err := id.ParseTenantID(raw)
		if err != nil {
			continue
		}

		t, err := s.tenants.GetTenant(ctx, tid)
		if err != nil {
			if !errors.Is(err, tether.ErrNotFound) {
				s.log.Warn("tether: placement sweep could not read a tenant", slog.String("tenant", raw), slog.Any("error", err))
			}

			continue
		}

		// A tenant with no cell, or one placed here since the list was
		// read, is the broker's to judge (its home may be the default
		// cell); one placed elsewhere has moved.
		if t.Cell != "" && t.Cell != s.cell && s.onMoved != nil {
			s.onMoved(t.ID)
		}

		n += s.node.EnforcePlacement(ctx, t)
	}

	return n, nil
}

// placedHere returns the IDs of every tenant placed in the node's cell.
func (s *Sweeper) placedHere(ctx context.Context) (map[string]struct{}, error) {
	out := make(map[string]struct{})

	for offset := 0; ; offset += sweepPage {
		page, err := s.tenants.ListTenants(ctx, tenant.ListFilter{Cell: s.cell, Limit: sweepPage, Offset: offset})
		if err != nil {
			return nil, err
		}

		for _, t := range page {
			out[t.ID.String()] = struct{}{}
		}

		if len(page) < sweepPage {
			return out, nil
		}
	}
}
