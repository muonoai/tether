package postgres

import (
	"context"

	"github.com/xraph/grove/migrate"
)

// Client certificates: each tenant's CA (its key sealed, base64), the record
// of every certificate a CA issued, and the device flag that refuses its key
// once it must connect with a certificate. A NULL revoked_at is a
// certificate that is not revoked.
func init() {
	Migrations.Add(
		func(ctx context.Context, db *migrate.DB) error {
			_, err := db.Exec(ctx, `
CREATE TABLE IF NOT EXISTS tether_tenant_cas (
    tenant_id     TEXT COLLATE "C" PRIMARY KEY,
    certificate   TEXT NOT NULL,
    encrypted_key TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS tether_certificates (
    tenant_id      TEXT COLLATE "C" NOT NULL,
    serial         TEXT COLLATE "C" NOT NULL,
    device_id      TEXT COLLATE "C" NOT NULL,
    fingerprint    TEXT NOT NULL,
    not_before     TIMESTAMPTZ NOT NULL,
    not_after      TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    revoked_at     TIMESTAMPTZ,
    revoked_reason TEXT NOT NULL DEFAULT '',
    PRIMARY KEY (tenant_id, serial)
);

CREATE INDEX IF NOT EXISTS idx_tether_certificates_device ON tether_certificates (tenant_id, device_id, created_at, serial);
CREATE INDEX IF NOT EXISTS idx_tether_certificates_revoked ON tether_certificates (tenant_id, revoked_at, serial) WHERE revoked_at IS NOT NULL;

ALTER TABLE tether_devices ADD COLUMN IF NOT EXISTS cert_required BOOLEAN NOT NULL DEFAULT FALSE;
`)

			return err
		},
		func(ctx context.Context, db *migrate.DB) error {
			_, err := db.Exec(ctx, `
ALTER TABLE tether_devices DROP COLUMN IF EXISTS cert_required;
DROP INDEX IF EXISTS idx_tether_certificates_revoked;
DROP INDEX IF EXISTS idx_tether_certificates_device;
DROP TABLE IF EXISTS tether_certificates;
DROP TABLE IF EXISTS tether_tenant_cas;
`)

			return err
		},
	)
}
