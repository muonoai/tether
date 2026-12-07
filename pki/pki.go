// Package pki issues device client certificates from a CA of each tenant,
// and holds the records that go with them.
//
// Every tenant can have one CA: an ECDSA P-256 self-signed certificate whose
// private key is stored sealed with AES-256-GCM (Sealer). A device gets a
// leaf certificate from a CSR it signed itself, so its private key never
// leaves it. The leaf names the device in a URI SAN,
// urn:tether:tenant:<tenant ID>:device:<device ID>, which is how the broker
// finds the tenant whose CA must have signed it (auth.Certificates). The
// CA, Certificate and Store types are what the store backends persist.
package pki

import (
	"context"
	"errors"
	"time"

	"github.com/muonoai/tether/id"
)

// CA is a tenant's certificate authority as stored: its certificate, and its
// private key sealed by a Sealer for that tenant.
type CA struct {
	// TenantID is the tenant the CA signs for. A tenant has at most one.
	TenantID id.TenantID `json:"tenant_id"`

	// CertificatePEM is the CA certificate, one PEM block.
	CertificatePEM string `json:"certificate_pem"`

	// EncryptedKey is the CA's PKCS #8 private key sealed with Sealer.Seal
	// under the tenant's ID. It never leaves the process in a response.
	EncryptedKey []byte `json:"-"`

	CreatedAt time.Time `json:"created_at"`
}

// Validate reports whether c can be stored. The error is not a tether
// sentinel; a store wraps it with tether.ErrInvalidInput.
func (c *CA) Validate() error {
	switch {
	case c == nil:
		return errors.New("CA is required")
	case c.TenantID.IsNil():
		return errors.New("tenant ID is required")
	case c.CertificatePEM == "":
		return errors.New("CA certificate is required")
	case len(c.EncryptedKey) == 0:
		return errors.New("CA key is required")
	}

	return nil
}

// Certificate is the record of one leaf certificate a tenant's CA issued.
// The certificate itself is not kept: the record is what the broker checks
// a presented certificate against, and what the CRL is built from.
type Certificate struct {
	// Serial is the certificate's serial number in lowercase hex, 32
	// characters. It is unique within the tenant.
	Serial string `json:"serial"`

	TenantID id.TenantID `json:"tenant_id"`
	DeviceID id.DeviceID `json:"device_id"`

	// FingerprintSHA256 is the lowercase hex SHA-256 of the certificate's
	// DER encoding. The broker accepts only the exact certificate issued.
	FingerprintSHA256 string `json:"fingerprint_sha256"`

	NotBefore time.Time `json:"not_before"`
	NotAfter  time.Time `json:"not_after"`
	CreatedAt time.Time `json:"created_at"`

	// RevokedAt is when the certificate was revoked, nil while it is not.
	RevokedAt *time.Time `json:"revoked_at,omitempty"`

	// RevokedReason is what the revoke gave as its reason.
	RevokedReason string `json:"revoked_reason,omitempty"`
}

// Revoked reports whether the certificate has been revoked.
func (c *Certificate) Revoked() bool { return c.RevokedAt != nil }

// Validate reports whether c can be stored. The error is not a tether
// sentinel; a store wraps it with tether.ErrInvalidInput.
func (c *Certificate) Validate() error {
	switch {
	case c == nil:
		return errors.New("certificate is required")
	case c.TenantID.IsNil():
		return errors.New("tenant ID is required")
	case c.DeviceID.IsNil():
		return errors.New("device ID is required")
	case CheckSerial(c.Serial) != nil:
		return CheckSerial(c.Serial)
	case c.FingerprintSHA256 == "":
		return errors.New("fingerprint is required")
	case c.NotBefore.IsZero() || c.NotAfter.IsZero():
		return errors.New("validity window is required")
	}

	return nil
}

// Store persists tenant CAs and the records of the certificates they issue.
//
// Errors wrap the sentinels in the root tether package: a missing record
// wraps tether.ErrNotFound, a second CA for a tenant or a serial the tenant
// already has wraps tether.ErrConflict, and an invalid record wraps
// tether.ErrInvalidInput. A store does not check that the tenant or the
// device exists; the service layer does.
type Store interface {
	// CreateCA stores c. It sets CreatedAt when it is zero and normalises a
	// set one to UTC at microsecond precision.
	CreateCA(ctx context.Context, c *CA) error

	// GetCA returns the tenant's CA.
	GetCA(ctx context.Context, tenantID id.TenantID) (*CA, error)

	// CreateCertificate stores the record. It sets CreatedAt when it is
	// zero and normalises the times to UTC at microsecond precision.
	CreateCertificate(ctx context.Context, c *Certificate) error

	// GetCertificate returns the tenant's certificate with the serial. A
	// serial of another tenant is reported as tether.ErrNotFound.
	GetCertificate(ctx context.Context, tenantID id.TenantID, serial string) (*Certificate, error)

	// ListCertificates returns the certificates issued to the device,
	// ordered by CreatedAt ascending, then serial.
	ListCertificates(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) ([]*Certificate, error)

	// ListRevokedCertificates returns the tenant's revoked certificates,
	// ordered by RevokedAt ascending, then serial.
	ListRevokedCertificates(ctx context.Context, tenantID id.TenantID) ([]*Certificate, error)

	// RevokeCertificate marks the certificate revoked at at with reason,
	// and returns the record. A certificate already revoked keeps its
	// first revocation and is returned as it is.
	RevokeCertificate(ctx context.Context, tenantID id.TenantID, serial, reason string, at time.Time) (*Certificate, error)
}
