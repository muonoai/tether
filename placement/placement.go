// Package placement runs a node of a deployment of several cells, where
// every tenant lives in exactly one cell (tenant.Tenant.Cell): the config,
// a cached directory of the registered cells, the sweep that disconnects a
// moved tenant's clients, and an SNI router that sends a TLS connection to
// its tenant's cell.
package placement

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/muonoai/tether/cell"
)

// Defaults for DefaultConfig.
const (
	// DefaultSweepInterval is how often a node checks that its live tenants
	// still live in its cell.
	DefaultSweepInterval = 15 * time.Second

	// DefaultCacheTTL is how long Directory serves a cell from memory, the
	// same as the tenant resolve cache.
	DefaultCacheTTL = 30 * time.Second
)

// Config is the placement section of the extension's config.
type Config struct {
	// Enabled makes the node one cell among several: a tenant that lives
	// elsewhere is redirected at CONNECT and disconnected when it moves
	// away. Off, the default, serves every tenant whatever its cell says.
	Enabled bool `yaml:"enabled" json:"enabled"`

	// Cell is this node's cell. Empty takes cluster.cell, and one of the two
	// is required.
	Cell string `yaml:"cell" json:"cell"`

	// DefaultCell is the home of a tenant with no cell, and where a tenant
	// created without one is placed. Required, and the same on every node
	// of every cell.
	DefaultCell string `yaml:"default_cell" json:"default_cell"`

	// SweepInterval is how often the node checks that its live tenants
	// still live in its cell (Sweeper). Default 15 s.
	SweepInterval time.Duration `yaml:"sweep_interval" json:"sweep_interval"`

	// Router runs an SNI router beside the broker (Router), when its
	// listen address is set: a TLS connection to it goes to the cell of
	// the tenant whose hostname the ClientHello names.
	Router RouterConfig `yaml:"router" json:"router"`
}

// DefaultConfig returns placement off, sweeping every 15 s once on.
func DefaultConfig() Config {
	return Config{SweepInterval: DefaultSweepInterval}
}

// Validate reports whether an enabled config can run, with clusterCell the
// node's cluster.cell ("" without a cell). The node's cell must be set here
// or there and agree when both are. Off, nothing is checked.
func (c Config) Validate(clusterCell string) error {
	if !c.Enabled {
		if c.Router.Listen != "" {
			return errors.New("placement: router.listen needs placement.enabled")
		}

		return nil
	}

	own := c.NodeCell(clusterCell)
	if own == "" {
		return errors.New("placement: cell is required when cluster.cell is not set")
	}

	if err := cell.CheckName(own); err != nil {
		return fmt.Errorf("placement: cell: %w", err)
	}

	if c.Cell != "" && clusterCell != "" && c.Cell != clusterCell {
		return fmt.Errorf("placement: cell %q is not cluster.cell %q", c.Cell, clusterCell)
	}

	if err := cell.CheckName(c.DefaultCell); err != nil {
		return fmt.Errorf("placement: default_cell: %w", err)
	}

	if c.SweepInterval < 0 {
		return errors.New("placement: sweep_interval must not be negative")
	}

	return c.Router.Validate()
}

// NodeCell is this node's cell: Cell, or clusterCell when Cell is empty.
func (c Config) NodeCell(clusterCell string) string {
	if c.Cell != "" {
		return c.Cell
	}

	return clusterCell
}

// Interval is SweepInterval, or DefaultSweepInterval when it is zero.
func (c Config) Interval() time.Duration {
	if c.SweepInterval > 0 {
		return c.SweepInterval
	}

	return DefaultSweepInterval
}

// CellGetter reads one registered cell. cell.Store is one.
type CellGetter interface {
	GetCell(ctx context.Context, name string) (*cell.Cell, error)
}

// Directory serves registered cells from memory for a TTL (DefaultCacheTTL),
// over a CellGetter. It is the broker's CellDirectory and the SNI router's
// cell lookup. A lookup error, a missing cell included, is never cached, so
// a cell registered later is found at once.
type Directory struct {
	get CellGetter
	ttl time.Duration
	now func() time.Time

	mu      sync.Mutex
	entries map[string]dirEntry
}

type dirEntry struct {
	cell    cell.Cell
	expires time.Time
}

// NewDirectory returns a Directory over get with the default TTL.
func NewDirectory(get CellGetter) *Directory {
	return &Directory{get: get, ttl: DefaultCacheTTL, now: time.Now, entries: make(map[string]dirEntry)}
}

// Cell returns the registered cell named name, a copy the caller may
// change.
func (d *Directory) Cell(ctx context.Context, name string) (*cell.Cell, error) {
	now := d.now()

	d.mu.Lock()

	if e, ok := d.entries[name]; ok && now.Before(e.expires) {
		d.mu.Unlock()

		cp := e.cell

		return &cp, nil
	}

	d.mu.Unlock()

	c, err := d.get.GetCell(ctx, name)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	d.entries[name] = dirEntry{cell: *c, expires: now.Add(d.ttl)}
	d.mu.Unlock()

	cp := *c

	return &cp, nil
}

// Evict drops name from the cache, so the next lookup reads it again.
func (d *Directory) Evict(name string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	delete(d.entries, name)
}
