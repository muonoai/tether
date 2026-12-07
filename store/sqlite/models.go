package sqlite

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/xraph/grove"

	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/tenant"
)

// Timestamps are stored as unix microseconds. See Migrations for why.

type tenantModel struct {
	grove.BaseModel `grove:"table:tether_tenants"`

	ID         string `grove:"id,pk"`
	AppID      string `grove:"app_id,notnull"`
	ExternalID string `grove:"external_id,notnull"`
	Name       string `grove:"name,notnull"`
	Enabled    bool   `grove:"enabled,notnull"`
	Limits     string `grove:"limits,notnull"` // JSON object
	Cell       string `grove:"cell,notnull"`
	Hostname   string `grove:"hostname,notnull"`
	CreatedAt  int64  `grove:"created_at,notnull"`
	UpdatedAt  int64  `grove:"updated_at,notnull"`
}

type cellModel struct {
	grove.BaseModel `grove:"table:tether_cells"`

	Name            string `grove:"name,pk"`
	ServerReference string `grove:"server_reference,notnull"`
	Address         string `grove:"address,notnull"`
	CreatedAt       int64  `grove:"created_at,notnull"`
	UpdatedAt       int64  `grove:"updated_at,notnull"`
}

type deviceModel struct {
	grove.BaseModel `grove:"table:tether_devices"`

	ID           string `grove:"id,pk"`
	TenantID     string `grove:"tenant_id,notnull"`
	Name         string `grove:"name,notnull"`
	KeyID        string `grove:"key_id,notnull"`
	ClientID     string `grove:"client_id,notnull"`
	Roles        string `grove:"roles,notnull"`    // JSON array, or null
	Metadata     string `grove:"metadata,notnull"` // JSON object, or null
	CertRequired bool   `grove:"cert_required,notnull"`
	CreatedAt    int64  `grove:"created_at,notnull"`
	UpdatedAt    int64  `grove:"updated_at,notnull"`
}

type caModel struct {
	grove.BaseModel `grove:"table:tether_tenant_cas"`

	TenantID     string `grove:"tenant_id,pk"`
	Certificate  string `grove:"certificate,notnull"`
	EncryptedKey string `grove:"encrypted_key,notnull"` // base64
	CreatedAt    int64  `grove:"created_at,notnull"`
}

type certificateModel struct {
	grove.BaseModel `grove:"table:tether_certificates"`

	TenantID      string `grove:"tenant_id,pk"`
	Serial        string `grove:"serial,pk"`
	DeviceID      string `grove:"device_id,notnull"`
	Fingerprint   string `grove:"fingerprint,notnull"`
	NotBefore     int64  `grove:"not_before,notnull"`
	NotAfter      int64  `grove:"not_after,notnull"`
	CreatedAt     int64  `grove:"created_at,notnull"`
	RevokedAt     *int64 `grove:"revoked_at"`
	RevokedReason string `grove:"revoked_reason,notnull"`
}

// normalize returns t as UTC truncated to microseconds, the precision the
// column holds.
func normalize(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

func toMicros(t time.Time) int64 { return t.UnixMicro() }

func fromMicros(us int64) time.Time { return time.UnixMicro(us).UTC() }

func tenantToModel(t *tenant.Tenant, created, updated time.Time) (*tenantModel, error) {
	limits, err := json.Marshal(t.Limits)
	if err != nil {
		return nil, fmt.Errorf("limits: %w", err)
	}

	return &tenantModel{
		ID:         t.ID.String(),
		AppID:      t.AppID,
		ExternalID: t.ExternalID,
		Name:       t.Name,
		Enabled:    t.Enabled,
		Limits:     string(limits),
		Cell:       t.Cell,
		Hostname:   t.Hostname,
		CreatedAt:  toMicros(created),
		UpdatedAt:  toMicros(updated),
	}, nil
}

func tenantFromModel(m *tenantModel) (*tenant.Tenant, error) {
	tid, err := id.ParseTenantID(m.ID)
	if err != nil {
		return nil, fmt.Errorf("tenant ID %q: %w", m.ID, err)
	}

	var limits tenant.Limits
	if err := json.Unmarshal([]byte(m.Limits), &limits); err != nil {
		return nil, fmt.Errorf("limits of %s: %w", m.ID, err)
	}

	return &tenant.Tenant{
		ID:         tid,
		AppID:      m.AppID,
		ExternalID: m.ExternalID,
		Name:       m.Name,
		Enabled:    m.Enabled,
		Limits:     limits,
		Cell:       m.Cell,
		Hostname:   m.Hostname,
		CreatedAt:  fromMicros(m.CreatedAt),
		UpdatedAt:  fromMicros(m.UpdatedAt),
	}, nil
}

func deviceToModel(d *device.Device, created, updated time.Time) (*deviceModel, error) {
	// A nil slice or map encodes as JSON null and an empty one as [] or {},
	// so the difference survives a round trip.
	roles, err := json.Marshal(d.Roles)
	if err != nil {
		return nil, fmt.Errorf("roles: %w", err)
	}

	metadata, err := json.Marshal(d.Metadata)
	if err != nil {
		return nil, fmt.Errorf("metadata: %w", err)
	}

	return &deviceModel{
		ID:           d.ID.String(),
		TenantID:     d.TenantID.String(),
		Name:         d.Name,
		KeyID:        d.KeyID,
		ClientID:     d.ClientID,
		Roles:        string(roles),
		Metadata:     string(metadata),
		CertRequired: d.CertRequired,
		CreatedAt:    toMicros(created),
		UpdatedAt:    toMicros(updated),
	}, nil
}

func deviceFromModel(m *deviceModel) (*device.Device, error) {
	did, err := id.ParseDeviceID(m.ID)
	if err != nil {
		return nil, fmt.Errorf("device ID %q: %w", m.ID, err)
	}

	tid, err := id.ParseTenantID(m.TenantID)
	if err != nil {
		return nil, fmt.Errorf("tenant ID %q of device %s: %w", m.TenantID, m.ID, err)
	}

	var roles []string
	if err := json.Unmarshal([]byte(m.Roles), &roles); err != nil {
		return nil, fmt.Errorf("roles of %s: %w", m.ID, err)
	}

	var metadata map[string]any
	if err := json.Unmarshal([]byte(m.Metadata), &metadata); err != nil {
		return nil, fmt.Errorf("metadata of %s: %w", m.ID, err)
	}

	return &device.Device{
		ID:           did,
		TenantID:     tid,
		Name:         m.Name,
		KeyID:        m.KeyID,
		ClientID:     m.ClientID,
		Roles:        roles,
		Metadata:     metadata,
		CertRequired: m.CertRequired,
		CreatedAt:    fromMicros(m.CreatedAt),
		UpdatedAt:    fromMicros(m.UpdatedAt),
	}, nil
}

func cellToModel(c *cell.Cell, created, updated time.Time) *cellModel {
	return &cellModel{
		Name:            c.Name,
		ServerReference: c.ServerReference,
		Address:         c.Address,
		CreatedAt:       toMicros(created),
		UpdatedAt:       toMicros(updated),
	}
}

func cellFromModel(m *cellModel) (*cell.Cell, error) {
	return &cell.Cell{
		Name:            m.Name,
		ServerReference: m.ServerReference,
		Address:         m.Address,
		CreatedAt:       fromMicros(m.CreatedAt),
		UpdatedAt:       fromMicros(m.UpdatedAt),
	}, nil
}

func caToModel(c *pki.CA, created time.Time) *caModel {
	return &caModel{
		TenantID:     c.TenantID.String(),
		Certificate:  c.CertificatePEM,
		EncryptedKey: base64.StdEncoding.EncodeToString(c.EncryptedKey),
		CreatedAt:    toMicros(created),
	}
}

func caFromModel(m *caModel) (*pki.CA, error) {
	tid, err := id.ParseTenantID(m.TenantID)
	if err != nil {
		return nil, fmt.Errorf("tenant ID %q of CA: %w", m.TenantID, err)
	}

	key, err := base64.StdEncoding.DecodeString(m.EncryptedKey)
	if err != nil {
		return nil, fmt.Errorf("key of CA %s: %w", m.TenantID, err)
	}

	return &pki.CA{TenantID: tid, CertificatePEM: m.Certificate, EncryptedKey: key, CreatedAt: fromMicros(m.CreatedAt)}, nil
}

func certificateToModel(c *pki.Certificate) *certificateModel {
	m := &certificateModel{
		TenantID:      c.TenantID.String(),
		Serial:        c.Serial,
		DeviceID:      c.DeviceID.String(),
		Fingerprint:   c.FingerprintSHA256,
		NotBefore:     toMicros(c.NotBefore),
		NotAfter:      toMicros(c.NotAfter),
		CreatedAt:     toMicros(c.CreatedAt),
		RevokedReason: c.RevokedReason,
	}

	if c.RevokedAt != nil {
		at := toMicros(*c.RevokedAt)
		m.RevokedAt = &at
	}

	return m
}

func certificateFromModel(m *certificateModel) (*pki.Certificate, error) {
	tid, err := id.ParseTenantID(m.TenantID)
	if err != nil {
		return nil, fmt.Errorf("tenant ID %q of certificate %s: %w", m.TenantID, m.Serial, err)
	}

	did, err := id.ParseDeviceID(m.DeviceID)
	if err != nil {
		return nil, fmt.Errorf("device ID %q of certificate %s: %w", m.DeviceID, m.Serial, err)
	}

	c := &pki.Certificate{
		Serial:            m.Serial,
		TenantID:          tid,
		DeviceID:          did,
		FingerprintSHA256: m.Fingerprint,
		NotBefore:         fromMicros(m.NotBefore),
		NotAfter:          fromMicros(m.NotAfter),
		CreatedAt:         fromMicros(m.CreatedAt),
		RevokedReason:     m.RevokedReason,
	}

	if m.RevokedAt != nil {
		at := fromMicros(*m.RevokedAt)
		c.RevokedAt = &at
	}

	return c, nil
}
