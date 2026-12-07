package sqlite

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
    name             TEXT PRIMARY KEY,
    server_reference TEXT NOT NULL DEFAULT '',
    address          TEXT NOT NULL DEFAULT '',
    created_at       INTEGER NOT NULL,
    updated_at       INTEGER NOT NULL
);

ALTER TABLE tether_tenants ADD COLUMN cell TEXT NOT NULL DEFAULT '';
ALTER TABLE tether_tenants ADD COLUMN hostname TEXT NOT NULL DEFAULT '';

CREATE UNIQUE INDEX IF NOT EXISTS idx_tether_tenants_hostname ON tether_tenants (hostname) WHERE hostname <> '';
CREATE INDEX IF NOT EXISTS idx_tether_tenants_cell ON tether_tenants (cell, created_at, id);
`)

			return err
		},
		func(ctx context.Context, db *migrate.DB) error {
			_, err := db.Exec(ctx, `
DROP INDEX IF EXISTS idx_tether_tenants_cell;
DROP INDEX IF EXISTS idx_tether_tenants_hostname;
ALTER TABLE tether_tenants DROP COLUMN hostname;
ALTER TABLE tether_tenants DROP COLUMN cell;
DROP TABLE IF EXISTS tether_cells;
`)

			return err
		},
	)
}
