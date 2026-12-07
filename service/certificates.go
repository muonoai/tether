package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
)

const (
	// maxCommonName is the longest CA common name, X.509's upper bound.
	maxCommonName = 64

	// maxRevokeReason caps the reason a revoke records.
	maxRevokeReason = 512

	// minValidity is the shortest validity a request may ask for. Anything
	// shorter is a mistake, most likely seconds sent where the API reads a
	// bare number as nanoseconds.
	minValidity = time.Minute
)

// errValidity is what a validity under minValidity gets.
var errValidity = fmt.Errorf("%w: validity must be at least 1m, a duration such as \"720h\"", tether.ErrInvalidInput)

// CertificateStore is the part of the store Certificates uses. Every
// store.Store satisfies it.
type CertificateStore interface {
	pki.Store
	GetDevice(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) (*device.Device, error)
	SetCertRequired(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID, required bool) (*device.Device, error)
}

// Invalidator makes a credential change take effect on live connections and
// in the authenticators' caches. events.NewReactor and
// events.NewClusterReactor return one; the cluster one does it on every node
// of the cell. Certificates hands it a certificate's serial as keyID when
// the certificate is revoked (the reactor evicts it from both
// authenticators' caches and disconnects the connections authenticated with
// it), and a device's key ID when the device's CertRequired changes.
type Invalidator interface {
	KeyInvalidated(ctx context.Context, keyID string, disconnect bool)
}

// CertificatesOption configures a Certificates service.
type CertificatesOption func(*Certificates)

// WithInvalidator makes revokes and CertRequired changes reach live
// connections and the authenticators' caches through inv. Without it a
// revoked certificate keeps working until the certificate authenticator's
// cache entry expires (60 s by default) and its open connections stay up
// until they end.
func WithInvalidator(inv Invalidator) CertificatesOption {
	return func(c *Certificates) { c.inv = inv }
}

// Certificates manages each tenant's CA and the client certificates it
// issues to devices (package pki): create and read the CA, sign a device's
// CSR, list and revoke certificates, build the CRL, and require a device to
// connect with a certificate.
//
// The CA's private key is stored sealed with AES-256-GCM under the
// configured key and opened only to sign.
type Certificates struct {
	store   CertificateStore
	tenants *Tenants
	sealer  *pki.Sealer
	cfg     pki.Config
	inv     Invalidator
	now     func() time.Time
}

// NewCertificates returns the certificate service. cfg must carry a valid
// encryption key; its zero durations take pki's defaults. Its Enabled field
// is not looked at: the caller decided by building the service.
func NewCertificates(s CertificateStore, t *Tenants, cfg pki.Config, opts ...CertificatesOption) (*Certificates, error) {
	cfg.Enabled = true

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("tether: %w: %w", tether.ErrInvalidInput, err)
	}

	key, err := cfg.Key()
	if err != nil {
		return nil, fmt.Errorf("tether: %w: %w", tether.ErrInvalidInput, err)
	}

	sealer, err := pki.NewSealer(key)
	if err != nil {
		return nil, err
	}

	c := &Certificates{store: s, tenants: t, sealer: sealer, cfg: cfg.WithDefaults(), now: time.Now}

	for _, o := range opts {
		o(c)
	}

	return c, nil
}

// CertificateAuthority is a tenant's CA as the API shows it.
type CertificateAuthority struct {
	TenantID          id.TenantID `json:"tenant_id"`
	CertificatePEM    string      `json:"certificate_pem"`
	NotBefore         time.Time   `json:"not_before"`
	NotAfter          time.Time   `json:"not_after"`
	FingerprintSHA256 string      `json:"fingerprint_sha256"`
}

// CreateCAInput describes a tenant CA. An empty CommonName becomes
// "Tether device CA <tenant ID>", and a zero Validity the configured CA
// validity. A Validity under a minute is invalid.
type CreateCAInput struct {
	CommonName string
	Validity   time.Duration
}

// IssueInput is a device's certificate request. CSRPEM is the PEM CSR the
// device signed with its own key. A zero Validity takes the configured
// default, one over the configured maximum is cut to it, and one under a
// minute is invalid. RequireCert
// sets the device's CertRequired once the certificate is stored.
type IssueInput struct {
	CSRPEM      string
	Validity    time.Duration
	RequireCert bool
}

// IssuedCertificate is what Issue returns: the certificate, the chain the
// device presents (the leaf, then the CA), and the CA alone.
type IssuedCertificate struct {
	Serial   string      `json:"serial"`
	DeviceID id.DeviceID `json:"device_id"`

	// ClientID is the client ID the device must connect with: its pin, or
	// its device ID when it has none. It is the certificate's CN.
	ClientID string `json:"client_id"`

	CertificatePEM    string    `json:"certificate_pem"`
	ChainPEM          string    `json:"chain_pem"`
	CAPEM             string    `json:"ca_pem"`
	NotBefore         time.Time `json:"not_before"`
	NotAfter          time.Time `json:"not_after"`
	FingerprintSHA256 string    `json:"fingerprint_sha256"`
}

// CreateCA makes the tenant's CA: an ECDSA P-256 self-signed certificate,
// its key sealed before it is stored. An unknown tenant wraps
// tether.ErrNotFound, a tenant that has a CA tether.ErrConflict, and a bad
// common name or validity tether.ErrInvalidInput.
func (c *Certificates) CreateCA(ctx context.Context, tenantID id.TenantID, in CreateCAInput) (*CertificateAuthority, error) {
	name := strings.TrimSpace(in.CommonName)

	switch {
	case in.Validity < 0 || (in.Validity > 0 && in.Validity < minValidity):
		return nil, errValidity
	case len(name) > maxCommonName:
		return nil, fmt.Errorf("%w: common_name is longer than %d bytes", tether.ErrInvalidInput, maxCommonName)
	case strings.ContainsFunc(name, func(r rune) bool { return r < 0x20 || r == 0x7f }):
		return nil, fmt.Errorf("%w: common_name must not hold control characters", tether.ErrInvalidInput)
	}

	validity := in.Validity
	if validity == 0 {
		validity = c.cfg.CAValidity
	}

	if _, err := c.tenants.Get(ctx, tenantID); err != nil {
		return nil, err
	}

	// A cheap check first, so a second create costs no key generation. The
	// store's own conflict covers a race.
	if _, err := c.store.GetCA(ctx, tenantID); err == nil {
		return nil, fmt.Errorf("%w: the tenant has a CA", tether.ErrConflict)
	} else if !errors.Is(err, tether.ErrNotFound) {
		return nil, err
	}

	a, certPEM, keyDER, err := pki.GenerateCA(tenantID, name, validity, c.now())
	if err != nil {
		return nil, err
	}

	sealed, err := c.sealer.Seal(tenantID, keyDER)
	if err != nil {
		return nil, err
	}

	if err := c.store.CreateCA(ctx, &pki.CA{TenantID: tenantID, CertificatePEM: certPEM, EncryptedKey: sealed}); err != nil {
		return nil, err
	}

	return authorityInfo(tenantID, certPEM, a.Cert.Raw, a.Cert.NotBefore, a.Cert.NotAfter), nil
}

// GetCA returns the tenant's CA. A tenant without one wraps
// tether.ErrNotFound.
func (c *Certificates) GetCA(ctx context.Context, tenantID id.TenantID) (*CertificateAuthority, error) {
	rec, err := c.store.GetCA(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	cert, err := pki.ParseCertificatePEM(rec.CertificatePEM)
	if err != nil {
		return nil, err
	}

	return authorityInfo(tenantID, rec.CertificatePEM, cert.Raw, cert.NotBefore, cert.NotAfter), nil
}

// CRL returns the tenant's current CRL as PEM, signed by its CA, listing
// every certificate it revoked. A tenant without a CA wraps
// tether.ErrNotFound.
func (c *Certificates) CRL(ctx context.Context, tenantID id.TenantID) ([]byte, error) {
	a, err := c.authority(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	revoked, err := c.store.ListRevokedCertificates(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	return a.CRL(revoked, c.now())
}

// Issue signs a client certificate for the device from its CSR and records
// it: CN the device's pinned client ID (its device ID when unpinned), the
// URI SAN urn:tether:tenant:<tenant>:device:<device>, client auth only. The
// CSR's subject and SANs are ignored. With RequireCert the device's
// CertRequired is set afterwards (SetCertRequired).
//
// A bad CSR or validity wraps tether.ErrInvalidInput, an unknown device
// tether.ErrNotFound, and a tenant with no CA tether.ErrConflict.
func (c *Certificates) Issue(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID, in IssueInput) (*IssuedCertificate, error) {
	if in.Validity < 0 || (in.Validity > 0 && in.Validity < minValidity) {
		return nil, errValidity
	}

	validity := in.Validity
	if validity == 0 {
		validity = c.cfg.DefaultValidity
	}

	validity = min(validity, c.cfg.MaxValidity)

	csr, err := pki.ParseCSR(in.CSRPEM)
	if err != nil {
		return nil, err
	}

	d, err := c.store.GetDevice(ctx, tenantID, deviceID)
	if err != nil {
		return nil, err
	}

	a, err := c.authority(ctx, tenantID)
	if errors.Is(err, tether.ErrNotFound) {
		return nil, fmt.Errorf("%w: the tenant has no CA yet; create one first", tether.ErrConflict)
	}

	if err != nil {
		return nil, err
	}

	cn := d.ClientID
	if cn == "" {
		cn = d.ID.String()
	}

	now := c.now()

	issued, err := a.Issue(pki.Leaf{
		TenantID:   tenantID,
		DeviceID:   d.ID,
		CommonName: cn,
		PublicKey:  csr.PublicKey,
		NotBefore:  now.Add(-pki.Backdate),
		NotAfter:   now.Add(validity),
	})
	if err != nil {
		return nil, err
	}

	fingerprint := pki.Fingerprint(issued.DER)

	if err := c.store.CreateCertificate(ctx, &pki.Certificate{
		Serial:            issued.Serial,
		TenantID:          tenantID,
		DeviceID:          d.ID,
		FingerprintSHA256: fingerprint,
		NotBefore:         issued.Cert.NotBefore,
		NotAfter:          issued.Cert.NotAfter,
	}); err != nil {
		return nil, err
	}

	if in.RequireCert {
		if _, err := c.SetCertRequired(ctx, tenantID, d.ID, true); err != nil {
			return nil, fmt.Errorf("tether: certificate %s was issued but the device was not set to require one: %w", issued.Serial, err)
		}
	}

	leafPEM := pki.EncodeCertificate(issued.DER)
	caPEM := pki.EncodeCertificate(a.Cert.Raw)

	return &IssuedCertificate{
		Serial:            issued.Serial,
		DeviceID:          d.ID,
		ClientID:          cn,
		CertificatePEM:    leafPEM,
		ChainPEM:          leafPEM + caPEM,
		CAPEM:             caPEM,
		NotBefore:         issued.Cert.NotBefore,
		NotAfter:          issued.Cert.NotAfter,
		FingerprintSHA256: fingerprint,
	}, nil
}

// List returns the device's certificates, oldest first. An unknown device
// wraps tether.ErrNotFound.
func (c *Certificates) List(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) ([]*pki.Certificate, error) {
	if _, err := c.store.GetDevice(ctx, tenantID, deviceID); err != nil {
		return nil, err
	}

	return c.store.ListCertificates(ctx, tenantID, deviceID)
}

// Revoke revokes the tenant's certificate with the serial (hex, any case)
// and closes the connections authenticated with it, through the
// Invalidator. Revoking a revoked certificate returns it unchanged and
// closes its connections again. A malformed serial or a reason over 512
// bytes wraps tether.ErrInvalidInput, an unknown one tether.ErrNotFound.
func (c *Certificates) Revoke(ctx context.Context, tenantID id.TenantID, serial, reason string) (*pki.Certificate, error) {
	serial = pki.NormalizeSerial(serial)

	if err := pki.CheckSerial(serial); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	if len(reason) > maxRevokeReason {
		return nil, fmt.Errorf("%w: reason is longer than %d bytes", tether.ErrInvalidInput, maxRevokeReason)
	}

	rec, err := c.store.RevokeCertificate(ctx, tenantID, serial, reason, c.now())
	if err != nil {
		return nil, err
	}

	c.invalidate(ctx, serial, true)

	return rec, nil
}

// RevokeDeviceCertificates revokes every certificate of the device that is
// not revoked yet. Devices calls it when the device is revoked or deleted
// (WithCertificates), so neither leaves a certificate that still connects.
func (c *Certificates) RevokeDeviceCertificates(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID, reason string) error {
	certs, err := c.store.ListCertificates(ctx, tenantID, deviceID)
	if err != nil {
		return err
	}

	for _, cert := range certs {
		if cert.Revoked() {
			continue
		}

		if _, err := c.Revoke(ctx, tenantID, cert.Serial, reason); err != nil {
			return fmt.Errorf("tether: revoke certificate %s: %w", cert.Serial, err)
		}
	}

	return nil
}

// SetCertRequired sets whether the device may only connect with a client
// certificate, and returns the device. Turning it on refuses the device's
// key from then on and closes the connections made with it, through the
// Invalidator (connections made with a certificate stay). Turning it off
// drops the cached refusal. An unknown device wraps tether.ErrNotFound.
func (c *Certificates) SetCertRequired(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID, required bool) (*device.Device, error) {
	d, err := c.store.SetCertRequired(ctx, tenantID, deviceID, required)
	if err != nil {
		return nil, err
	}

	c.invalidate(ctx, d.KeyID, required)

	return d, nil
}

// invalidate tells the Invalidator, when there is one.
func (c *Certificates) invalidate(ctx context.Context, principal string, disconnect bool) {
	if c.inv != nil && principal != "" {
		c.inv.KeyInvalidated(ctx, principal, disconnect)
	}
}

// authority opens the tenant's CA for signing.
func (c *Certificates) authority(ctx context.Context, tenantID id.TenantID) (*pki.Authority, error) {
	rec, err := c.store.GetCA(ctx, tenantID)
	if err != nil {
		return nil, err
	}

	keyDER, err := c.sealer.Open(tenantID, rec.EncryptedKey)
	if err != nil {
		return nil, fmt.Errorf("tether: open the CA key of tenant %s (is certs.encryption_key the one it was made with?): %w", tenantID, err)
	}

	return pki.LoadAuthority(rec.CertificatePEM, keyDER)
}

func authorityInfo(tenantID id.TenantID, certPEM string, der []byte, notBefore, notAfter time.Time) *CertificateAuthority {
	return &CertificateAuthority{
		TenantID:          tenantID,
		CertificatePEM:    certPEM,
		NotBefore:         notBefore,
		NotAfter:          notAfter,
		FingerprintSHA256: pki.Fingerprint(der),
	}
}
