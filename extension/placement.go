package extension

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/xraph/forge"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/store"
)

// clusterCell is the node's cluster.cell, "" without a cell.
func (e *Extension) clusterCell() string {
	if !e.config.Cluster.Enabled {
		return ""
	}

	return e.config.Cluster.Cell
}

// nodeCell is the node's cell for placement.
func (e *Extension) nodeCell() string {
	return e.config.Placement.NodeCell(e.clusterCell())
}

// placementTenantOptions places a tenant created without a cell in the
// default cell, with placement on.
func (e *Extension) placementTenantOptions() []service.TenantsOption {
	if !e.config.Placement.Enabled {
		return nil
	}

	return []service.TenantsOption{service.WithDefaultCell(e.config.Placement.DefaultCell)}
}

// placementDeps sets the broker's Placement, with placement on, and warns
// when the node's own cell or the default cell is not registered: tenants
// can still be redirected here, but not created in the default cell, and
// nobody can be sent here with a Server Reference.
func (e *Extension) placementDeps(ctx context.Context, st store.Store, deps *broker.Deps) {
	cfg := e.config.Placement
	if !cfg.Enabled {
		return
	}

	deps.Placement = &broker.Placement{
		Cell:        e.nodeCell(),
		DefaultCell: cfg.DefaultCell,
		Cells:       placement.NewDirectory(st),
	}

	for _, name := range []string{e.nodeCell(), cfg.DefaultCell} {
		if _, err := st.GetCell(ctx, name); errors.Is(err, tether.ErrNotFound) {
			e.Logger().Warn("tether: cell is not registered; register it (POST /v1/cells) so clients can be redirected to it",
				forge.F("cell", name))
		}
	}
}

// startRouter starts the SNI router of this broker run, with placement on
// and placement.router.listen set. Its cell and hostname caches are its
// own: a moved hostname routes to the old cell for up to 30 s, which
// redirects a 5.0 client and refuses a 3.1.1 one meanwhile.
func (e *Extension) startRouter(ctx context.Context, st store.Store, log *slog.Logger) (*placement.Router, error) {
	cfg := e.config.Placement
	if !cfg.Enabled || cfg.Router.Listen == "" {
		return nil, nil //nolint:nilnil // no router is not an error
	}

	r := placement.NewRouter(cfg.Router, placement.NewHosts(st, cfg.DefaultCell), placement.NewDirectory(st), log)

	addr, err := r.Listen(ctx)
	if err != nil {
		return nil, fmt.Errorf("tether: %w", err)
	}

	e.Logger().Info("tether: sni router listening", forge.F("address", addr.String()),
		forge.F("fallback_cell", cfg.Router.FallbackCell))

	return r, nil
}

// startSweeper starts the placement sweep of this broker run, with
// placement on. The sweep evicts a moved tenant from the resolve cache, so
// the node's next CONNECT of it is redirected at once.
func (e *Extension) startSweeper(b *broker.Broker, st store.Store, tenants *service.Tenants, log *slog.Logger) *placement.Sweeper {
	cfg := e.config.Placement
	if !cfg.Enabled {
		return nil
	}

	s := placement.NewSweeper(b, st, e.nodeCell(), cfg.Interval(),
		placement.WithOnMoved(tenants.Evict), placement.WithLogger(log))
	s.Start()

	return s
}
