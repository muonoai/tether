package postgres

import (
	"context"

	"github.com/xraph/grove/migrate"
)

// Phase 3's cells: the cell registry, and each tenant's cell and hostname.
// An empty cell or hostname is "none", so the partial index keeps hostnames
// unique without counting the tenants that have none.
func init() {
	Migrations.Add(
		func(ctx context.Context, db *migrate.DB) error {
			_, err := db.Exec(ctx, `
CREATE TABLE IF NOT EXISTS tether_cells (
    name             TEXT COLLATE "C" PRIMARY KEY,
    server_reference TEXT NOT NULL DEFAULT '',
    address          TEXT NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE tether_tenants ADD COLUMN IF NOT EXISTS cell TEXT COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE tether_tenants ADD COLUMN IF NOT EXISTS hostname TEXT COLLATE "C" NOT NULL DEFAULT '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_tether_tenants_hostname ON tether_tenants (hostname) WHERE hostname <> '';
CREATE INDEX IF NOT EXISTS idx_tether_tenants_cell ON tether_tenants (cell, created_at, id);
`)

			return err
		},
		func(ctx context.Context, db *migrate.DB) error {
			_, err := db.Exec(ctx, `
DROP INDEX IF EXISTS idx_tether_tenants_cell;
DROP INDEX IF EXISTS idx_tether_tenants_hostname;
ALTER TABLE tether_tenants DROP COLUMN IF EXISTS hostname;
ALTER TABLE tether_tenants DROP COLUMN IF EXISTS cell;
DROP TABLE IF EXISTS tether_cells;
`)

			return err
		},
	)
}
