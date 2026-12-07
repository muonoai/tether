// Package sqlite implements store.Store on SQLite through Grove.
//
// Open the database with DSN so every pooled connection gets a busy timeout
// and immediate transactions, then hand the grove.DB to New.
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"modernc.org/sqlite"
	sqlitelib "modernc.org/sqlite/lib"

	"github.com/xraph/grove"
	"github.com/xraph/grove/drivers/sqlitedriver"
	"github.com/xraph/grove/migrate"

	// Migrate needs the sqlite migration executor registered, and a host that
	// only imports this package should not have to know that.
	_ "github.com/xraph/grove/drivers/sqlitedriver/sqlitemigrate"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/store"
	"github.com/muonoai/tether/tenant"
)

var _ store.Store = (*Store)(nil)

// Store is a SQLite-backed store.Store. It is safe for concurrent use.
type Store struct {
	db  *grove.DB
	sdb *sqlitedriver.SqliteDB
}

// New returns a Store on db, which must be opened with the sqlitedriver. Call
// Migrate before first use.
func New(db *grove.DB) *Store {
	return &Store{db: db, sdb: sqlitedriver.Unwrap(db)}
}

// DB returns the underlying grove database.
func (s *Store) DB() *grove.DB { return s.db }

func wrapErr(op string, err error) error {
	return fmt.Errorf("tether/sqlite: %s: %w", op, err)
}

func opErr(op string, sentinel error, detail string) error {
	if detail == "" {
		return fmt.Errorf("tether/sqlite: %s: %w", op, sentinel)
	}

	return fmt.Errorf("tether/sqlite: %s: %s: %w", op, detail, sentinel)
}

func invalidErr(op string, err error) error {
	return opErr(op, tether.ErrInvalidInput, err.Error())
}

func isNoRows(err error) bool { return errors.Is(err, sql.ErrNoRows) }

// isConflict reports whether err is a UNIQUE or PRIMARY KEY violation.
func isConflict(err error) bool {
	var se *sqlite.Error
	if !errors.As(err, &se) {
		return false
	}

	switch se.Code() {
	case sqlitelib.SQLITE_CONSTRAINT_UNIQUE, sqlitelib.SQLITE_CONSTRAINT_PRIMARYKEY:
		return true
	default:
		return false
	}
}

func now() time.Time { return normalize(time.Now()) }

// stamp returns t normalised, or the current time when t is zero.
func stamp(t, fallback time.Time) time.Time {
	if t.IsZero() {
		return fallback
	}

	return normalize(t)
}

// ── Lifecycle ───────────────────────────────────────────

// Migrate creates or upgrades the schema by running Migrations through grove's
// orchestrator, which holds a lock row while it works. It is safe to call
// repeatedly and from several processes at once. Each call builds its own
// executor, because grove's executor keeps the locked connection on itself.
func (s *Store) Migrate(ctx context.Context) error {
	executor, err := migrate.NewExecutorFor(s.sdb)
	if err != nil {
		return wrapErr("create migration executor", err)
	}

	if _, err := migrate.NewOrchestrator(executor, Migrations).Migrate(ctx); err != nil {
		return wrapErr("migrate", err)
	}

	return nil
}

// Ping checks that the database is reachable.
func (s *Store) Ping(ctx context.Context) error {
	if err := s.db.Ping(ctx); err != nil {
		return wrapErr("ping", err)
	}

	return nil
}

// Close closes the database.
func (s *Store) Close() error {
	if err := s.db.Close(); err != nil {
		return wrapErr("close", err)
	}

	return nil
}

// ── Tenants ─────────────────────────────────────────────

// CreateTenant implements tenant.Store.
func (s *Store) CreateTenant(ctx context.Context, t *tenant.Tenant) error {
	const op = "create tenant"

	if err := t.Validate(); err != nil {
		return invalidErr(op, err)
	}

	ts := now()
	created, updated := stamp(t.CreatedAt, ts), stamp(t.UpdatedAt, ts)

	m, err := tenantToModel(t, created, updated)
	if err != nil {
		return invalidErr(op, err)
	}

	if _, err := s.sdb.NewInsert(m).Exec(ctx); err != nil {
		if isConflict(err) {
			return opErr(op, tether.ErrConflict, "tenant ID, app and external ID, or hostname already exists")
		}

		return wrapErr(op, err)
	}

	t.CreatedAt, t.UpdatedAt = created, updated

	return nil
}

// GetTenant implements tenant.Store.
func (s *Store) GetTenant(ctx context.Context, tenantID id.TenantID) (*tenant.Tenant, error) {
	const op = "get tenant"

	m := new(tenantModel)

	if err := s.sdb.NewSelect(m).Where("id = ?", tenantID.String()).Scan(ctx); err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, tenantID.String())
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, tenantFromModel)
}

// GetTenantByExternal implements tenant.Store.
func (s *Store) GetTenantByExternal(ctx context.Context, appID, externalID string) (*tenant.Tenant, error) {
	const op = "get tenant by external"

	m := new(tenantModel)

	err := s.sdb.NewSelect(m).
		Where("app_id = ?", appID).
		Where("external_id = ?", externalID).
		Scan(ctx)
	if err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, "")
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, tenantFromModel)
}

// GetTenantByHostname implements tenant.Store.
func (s *Store) GetTenantByHostname(ctx context.Context, hostname string) (*tenant.Tenant, error) {
	const op = "get tenant by hostname"

	if hostname == "" {
		return nil, opErr(op, tether.ErrNotFound, "empty hostname")
	}

	m := new(tenantModel)

	if err := s.sdb.NewSelect(m).Where("hostname = ?", hostname).Scan(ctx); err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, hostname)
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, tenantFromModel)
}

// UpdateTenant implements tenant.Store.
func (s *Store) UpdateTenant(ctx context.Context, t *tenant.Tenant) error {
	const op = "update tenant"

	if err := t.Validate(); err != nil {
		return invalidErr(op, err)
	}

	updated := now()

	m, err := tenantToModel(t, time.Time{}, updated)
	if err != nil {
		return invalidErr(op, err)
	}

	// created_at is left out, so the stored value stays, and RETURNING hands
	// it back for the caller's struct. updated_at moves forward with every
	// write, even past a clock behind the last writer's (tenant.Store).
	var created, stamped int64

	err = s.sdb.NewUpdate(m).
		Set("app_id = ?", m.AppID).
		Set("external_id = ?", m.ExternalID).
		Set("name = ?", m.Name).
		Set("enabled = ?", m.Enabled).
		Set("limits = ?", m.Limits).
		Set("cell = ?", m.Cell).
		Set("hostname = ?", m.Hostname).
		Set("updated_at = MAX(?, updated_at + 1)", m.UpdatedAt).
		Where("id = ?", m.ID).
		Returning("created_at", "updated_at").
		Scan(ctx, &created, &stamped)
	if err != nil {
		switch {
		case isNoRows(err):
			return opErr(op, tether.ErrNotFound, m.ID)
		case isConflict(err):
			return opErr(op, tether.ErrConflict, "app and external ID, or hostname, are already taken")
		default:
			return wrapErr(op, err)
		}
	}

	t.CreatedAt, t.UpdatedAt = fromMicros(created), fromMicros(stamped)

	return nil
}

// DeleteTenant implements tenant.Store. It does not cascade to devices.
func (s *Store) DeleteTenant(ctx context.Context, tenantID id.TenantID) error {
	const op = "delete tenant"

	res, err := s.sdb.NewDelete((*tenantModel)(nil)).Where("id = ?", tenantID.String()).Exec(ctx)
	if err != nil {
		return wrapErr(op, err)
	}

	return requireAffected(op, res, tenantID.String())
}

// ListTenants implements tenant.Store, ordered by CreatedAt ascending, then ID.
func (s *Store) ListTenants(ctx context.Context, f tenant.ListFilter) ([]*tenant.Tenant, error) {
	const op = "list tenants"

	if err := f.Validate(); err != nil {
		return nil, invalidErr(op, err)
	}

	var models []tenantModel

	sel := s.sdb.NewSelect(&models).OrderExpr("created_at, id")
	if f.Cell != "" {
		sel = sel.Where("cell = ?", f.Cell)
	}

	q := page(sel, f.Limit, f.Offset)
	if err := q.Scan(ctx); err != nil && !isNoRows(err) {
		return nil, wrapErr(op, err)
	}

	out := make([]*tenant.Tenant, 0, len(models))

	for i := range models {
		t, err := decode(op, &models[i], tenantFromModel)
		if err != nil {
			return nil, err
		}

		out = append(out, t)
	}

	return out, nil
}

// ── Cells ───────────────────────────────────────────────

// CreateCell implements cell.Store.
func (s *Store) CreateCell(ctx context.Context, c *cell.Cell) error {
	const op = "create cell"

	if err := c.Validate(); err != nil {
		return invalidErr(op, err)
	}

	ts := now()
	created, updated := stamp(c.CreatedAt, ts), stamp(c.UpdatedAt, ts)

	if _, err := s.sdb.NewInsert(cellToModel(c, created, updated)).Exec(ctx); err != nil {
		if isConflict(err) {
			return opErr(op, tether.ErrConflict, "cell "+c.Name+" exists")
		}

		return wrapErr(op, err)
	}

	c.CreatedAt, c.UpdatedAt = created, updated

	return nil
}

// GetCell implements cell.Store.
func (s *Store) GetCell(ctx context.Context, name string) (*cell.Cell, error) {
	const op = "get cell"

	m := new(cellModel)

	if err := s.sdb.NewSelect(m).Where("name = ?", name).Scan(ctx); err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, name)
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, cellFromModel)
}

// UpdateCell implements cell.Store.
func (s *Store) UpdateCell(ctx context.Context, c *cell.Cell) error {
	const op = "update cell"

	if err := c.Validate(); err != nil {
		return invalidErr(op, err)
	}

	m := cellToModel(c, time.Time{}, now())

	var created, stamped int64

	err := s.sdb.NewUpdate(m).
		Set("server_reference = ?", m.ServerReference).
		Set("address = ?", m.Address).
		Set("updated_at = ?", m.UpdatedAt).
		Where("name = ?", m.Name).
		Returning("created_at", "updated_at").
		Scan(ctx, &created, &stamped)
	if err != nil {
		if isNoRows(err) {
			return opErr(op, tether.ErrNotFound, m.Name)
		}

		return wrapErr(op, err)
	}

	c.CreatedAt, c.UpdatedAt = fromMicros(created), fromMicros(stamped)

	return nil
}

// DeleteCell implements cell.Store. It does not look at the cell's tenants.
func (s *Store) DeleteCell(ctx context.Context, name string) error {
	const op = "delete cell"

	res, err := s.sdb.NewDelete((*cellModel)(nil)).Where("name = ?", name).Exec(ctx)
	if err != nil {
		return wrapErr(op, err)
	}

	return requireAffected(op, res, name)
}

// ListCells implements cell.Store, ordered by name.
func (s *Store) ListCells(ctx context.Context) ([]*cell.Cell, error) {
	const op = "list cells"

	var models []cellModel

	if err := s.sdb.NewSelect(&models).OrderExpr("name").Scan(ctx); err != nil && !isNoRows(err) {
		return nil, wrapErr(op, err)
	}

	out := make([]*cell.Cell, 0, len(models))

	for i := range models {
		c, err := decode(op, &models[i], cellFromModel)
		if err != nil {
			return nil, err
		}

		out = append(out, c)
	}

	return out, nil
}

// ── Devices ─────────────────────────────────────────────

// CreateDevice implements device.Store.
func (s *Store) CreateDevice(ctx context.Context, d *device.Device) error {
	const op = "create device"

	if err := d.Validate(); err != nil {
		return invalidErr(op, err)
	}

	ts := now()
	created, updated := stamp(d.CreatedAt, ts), stamp(d.UpdatedAt, ts)

	m, err := deviceToModel(d, created, updated)
	if err != nil {
		return invalidErr(op, err)
	}

	if _, err := s.sdb.NewInsert(m).Exec(ctx); err != nil {
		if isConflict(err) {
			return opErr(op, tether.ErrConflict, "device ID or key ID already exists")
		}

		return wrapErr(op, err)
	}

	d.CreatedAt, d.UpdatedAt = created, updated

	return nil
}

// GetDevice implements device.Store.
func (s *Store) GetDevice(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) (*device.Device, error) {
	const op = "get device"

	m := new(deviceModel)

	err := s.sdb.NewSelect(m).
		Where("id = ?", deviceID.String()).
		Where("tenant_id = ?", tenantID.String()).
		Scan(ctx)
	if err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, deviceID.String())
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, deviceFromModel)
}

// GetDeviceByKey implements device.Store.
func (s *Store) GetDeviceByKey(ctx context.Context, keyID string) (*device.Device, error) {
	const op = "get device by key"

	m := new(deviceModel)

	if err := s.sdb.NewSelect(m).Where("key_id = ?", keyID).Scan(ctx); err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, "")
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, deviceFromModel)
}

// UpdateDevice implements device.Store.
func (s *Store) UpdateDevice(ctx context.Context, d *device.Device) error {
	const op = "update device"

	if err := d.Validate(); err != nil {
		return invalidErr(op, err)
	}

	updated := now()

	m, err := deviceToModel(d, time.Time{}, updated)
	if err != nil {
		return invalidErr(op, err)
	}

	// The tenant is part of the match, so a device under another tenant is
	// not found. tenant_id and created_at are not in the column list.
	var (
		created      int64
		certRequired bool
	)

	err = s.sdb.NewUpdate(m).
		Column("name", "key_id", "client_id", "roles", "metadata", "updated_at").
		Where("id = ?", m.ID).
		Where("tenant_id = ?", m.TenantID).
		Returning("created_at", "cert_required").
		Scan(ctx, &created, &certRequired)
	if err != nil {
		switch {
		case isNoRows(err):
			return opErr(op, tether.ErrNotFound, m.ID)
		case isConflict(err):
			return opErr(op, tether.ErrConflict, "key ID is already assigned")
		default:
			return wrapErr(op, err)
		}
	}

	d.CreatedAt, d.UpdatedAt, d.CertRequired = fromMicros(created), updated, certRequired

	return nil
}

// SetCertRequired implements device.Store.
func (s *Store) SetCertRequired(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID, required bool) (*device.Device, error) {
	const op = "set cert required"

	res, err := s.sdb.NewUpdate(&deviceModel{}).
		Set("cert_required = ?", required).
		Set("updated_at = ?", toMicros(now())).
		Where("id = ?", deviceID.String()).
		Where("tenant_id = ?", tenantID.String()).
		Exec(ctx)
	if err != nil {
		return nil, wrapErr(op, err)
	}

	if err := requireAffected(op, res, deviceID.String()); err != nil {
		return nil, err
	}

	return s.GetDevice(ctx, tenantID, deviceID)
}

// DeleteDevice implements device.Store.
func (s *Store) DeleteDevice(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) error {
	const op = "delete device"

	res, err := s.sdb.NewDelete((*deviceModel)(nil)).
		Where("id = ?", deviceID.String()).
		Where("tenant_id = ?", tenantID.String()).
		Exec(ctx)
	if err != nil {
		return wrapErr(op, err)
	}

	return requireAffected(op, res, deviceID.String())
}

// ListDevices implements device.Store, ordered by CreatedAt ascending, then ID.
func (s *Store) ListDevices(ctx context.Context, f device.ListFilter) ([]*device.Device, error) {
	const op = "list devices"

	if err := f.Validate(); err != nil {
		return nil, invalidErr(op, err)
	}

	var models []deviceModel

	sel := s.sdb.NewSelect(&models).Where("tenant_id = ?", f.TenantID.String())
	if f.ClientID != "" {
		sel = sel.Where("client_id = ?", f.ClientID)
	}

	q := sel.
		OrderExpr("created_at, id")

	if err := page(q, f.Limit, f.Offset).Scan(ctx); err != nil && !isNoRows(err) {
		return nil, wrapErr(op, err)
	}

	out := make([]*device.Device, 0, len(models))

	for i := range models {
		d, err := decode(op, &models[i], deviceFromModel)
		if err != nil {
			return nil, err
		}

		out = append(out, d)
	}

	return out, nil
}

// CountDevices implements device.Store.
func (s *Store) CountDevices(ctx context.Context, tenantID id.TenantID) (int, error) {
	const op = "count devices"

	if tenantID.IsNil() {
		return 0, opErr(op, tether.ErrInvalidInput, "tenant ID is required")
	}

	n, err := s.sdb.NewSelect((*deviceModel)(nil)).Where("tenant_id = ?", tenantID.String()).Count(ctx)
	if err != nil {
		return 0, wrapErr(op, err)
	}

	return int(n), nil
}

// ── Certificates ────────────────────────────────────────

// CreateCA implements pki.Store.
func (s *Store) CreateCA(ctx context.Context, c *pki.CA) error {
	const op = "create CA"

	if err := c.Validate(); err != nil {
		return invalidErr(op, err)
	}

	created := stamp(c.CreatedAt, now())

	if _, err := s.sdb.NewInsert(caToModel(c, created)).Exec(ctx); err != nil {
		if isConflict(err) {
			return opErr(op, tether.ErrConflict, "the tenant has a CA")
		}

		return wrapErr(op, err)
	}

	c.CreatedAt = created

	return nil
}

// GetCA implements pki.Store.
func (s *Store) GetCA(ctx context.Context, tenantID id.TenantID) (*pki.CA, error) {
	const op = "get CA"

	m := new(caModel)

	if err := s.sdb.NewSelect(m).Where("tenant_id = ?", tenantID.String()).Scan(ctx); err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, tenantID.String())
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, caFromModel)
}

// CreateCertificate implements pki.Store.
func (s *Store) CreateCertificate(ctx context.Context, c *pki.Certificate) error {
	const op = "create certificate"

	if err := c.Validate(); err != nil {
		return invalidErr(op, err)
	}

	c.CreatedAt = stamp(c.CreatedAt, now())
	c.NotBefore, c.NotAfter = normalize(c.NotBefore), normalize(c.NotAfter)

	if c.RevokedAt != nil {
		at := normalize(*c.RevokedAt)
		c.RevokedAt = &at
	}

	if _, err := s.sdb.NewInsert(certificateToModel(c)).Exec(ctx); err != nil {
		if isConflict(err) {
			return opErr(op, tether.ErrConflict, "serial "+c.Serial+" exists")
		}

		return wrapErr(op, err)
	}

	return nil
}

// GetCertificate implements pki.Store.
func (s *Store) GetCertificate(ctx context.Context, tenantID id.TenantID, serial string) (*pki.Certificate, error) {
	const op = "get certificate"

	m := new(certificateModel)

	err := s.sdb.NewSelect(m).
		Where("tenant_id = ?", tenantID.String()).
		Where("serial = ?", serial).
		Scan(ctx)
	if err != nil {
		if isNoRows(err) {
			return nil, opErr(op, tether.ErrNotFound, serial)
		}

		return nil, wrapErr(op, err)
	}

	return decode(op, m, certificateFromModel)
}

// ListCertificates implements pki.Store, ordered by CreatedAt, then serial.
func (s *Store) ListCertificates(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) ([]*pki.Certificate, error) {
	var models []certificateModel

	err := s.sdb.NewSelect(&models).
		Where("tenant_id = ?", tenantID.String()).
		Where("device_id = ?", deviceID.String()).
		OrderExpr("created_at, serial").
		Scan(ctx)

	return certificates("list certificates", models, err)
}

// ListRevokedCertificates implements pki.Store, ordered by RevokedAt, then
// serial.
func (s *Store) ListRevokedCertificates(ctx context.Context, tenantID id.TenantID) ([]*pki.Certificate, error) {
	var models []certificateModel

	err := s.sdb.NewSelect(&models).
		Where("tenant_id = ?", tenantID.String()).
		Where("revoked_at IS NOT NULL").
		OrderExpr("revoked_at, serial").
		Scan(ctx)

	return certificates("list revoked certificates", models, err)
}

// certificates decodes the rows of a certificate list.
func certificates(op string, models []certificateModel, err error) ([]*pki.Certificate, error) {
	if err != nil && !isNoRows(err) {
		return nil, wrapErr(op, err)
	}

	out := make([]*pki.Certificate, 0, len(models))

	for i := range models {
		c, err := decode(op, &models[i], certificateFromModel)
		if err != nil {
			return nil, err
		}

		out = append(out, c)
	}

	return out, nil
}

// RevokeCertificate implements pki.Store. Only a row that is not revoked
// yet changes, so a second revoke keeps the first one's time and reason.
func (s *Store) RevokeCertificate(ctx context.Context, tenantID id.TenantID, serial, reason string, at time.Time) (*pki.Certificate, error) {
	const op = "revoke certificate"

	_, err := s.sdb.NewUpdate(&certificateModel{}).
		Set("revoked_at = ?", toMicros(at)).
		Set("revoked_reason = ?", reason).
		Where("tenant_id = ?", tenantID.String()).
		Where("serial = ?", serial).
		Where("revoked_at IS NULL").
		Exec(ctx)
	if err != nil {
		return nil, wrapErr(op, err)
	}

	return s.GetCertificate(ctx, tenantID, serial)
}

// ── Helpers ─────────────────────────────────────────────

// page applies limit and offset. Limit zero means no limit. SQLite rejects
// OFFSET without LIMIT and Grove only writes LIMIT when it is positive, so an
// offset on its own gets a limit no table reaches.
func page(q *sqlitedriver.SelectQuery, limit, offset int) *sqlitedriver.SelectQuery {
	if limit == 0 && offset > 0 {
		limit = math.MaxInt32
	}

	if limit > 0 {
		q = q.Limit(limit)
	}

	if offset > 0 {
		q = q.Offset(offset)
	}

	return q
}

// requireAffected maps a write that touched no row to tether.ErrNotFound.
func requireAffected(op string, res interface{ RowsAffected() (int64, error) }, what string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return wrapErr(op, err)
	}

	if n == 0 {
		return opErr(op, tether.ErrNotFound, what)
	}

	return nil
}

func decode[M, T any](op string, m *M, fn func(*M) (*T, error)) (*T, error) {
	v, err := fn(m)
	if err != nil {
		return nil, wrapErr(op+": decode row", err)
	}

	return v, nil
}
