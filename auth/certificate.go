package auth

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/tenant"
)

// CertificateStore is what the certificate authenticator reads: the tenant's
// CA and the record of the certificate presented. Every store.Store
// satisfies it.
type CertificateStore interface {
	GetCA(ctx context.Context, tenantID id.TenantID) (*pki.CA, error)
	GetCertificate(ctx context.Context, tenantID id.TenantID, serial string) (*pki.Certificate, error)
}

// DeviceGetter finds a device by its tenant and ID. Every store.Store
// satisfies it.
type DeviceGetter interface {
	GetDevice(ctx context.Context, tenantID id.TenantID, deviceID id.DeviceID) (*device.Device, error)
}

// TenantGetter looks a tenant up by its Tether ID, and resolves it through
// the cache that tenant changes evict. *service.Tenants satisfies it.
type TenantGetter interface {
	TenantResolver
	Get(ctx context.Context, tenantID id.TenantID) (*tenant.Tenant, error)
}

// CertificateOption configures a Certificates authenticator.
type CertificateOption func(*Certificates)

// WithCertificateCacheTTL sets how long an accepted certificate is
// remembered. The default is 60 s. Zero or less turns the cache off. An
// entry never outlives the certificate.
func WithCertificateCacheTTL(d time.Duration) CertificateOption {
	return func(c *Certificates) { c.ttl = d }
}

// Certificates authenticates a CONNECT by the client certificate its TLS
// handshake presented, issued by the CA of the tenant the certificate names
// (package pki).
//
// Authenticate reads the tenant and device from the leaf's URI SAN, loads
// that tenant's CA, and verifies the leaf against it: signature, validity
// window and the client auth extended key usage. The serial must then be a
// record of that tenant and device, not revoked, with the leaf's exact
// SHA-256 fingerprint. The device must exist, the tenant must be enabled,
// and a device pinned to a client ID only connects with that client ID. The
// identity is PrincipalKind "certificate" with the serial as PrincipalID,
// the device's key as KeyID (its roles are the grants) and the leaf's
// NotAfter as ExpiresAt, so the broker ends the session there.
//
// The MQTT username and password are ignored. A certificate that is not the
// tenant's, is unknown, revoked or expired is ErrBadCredentials (CONNACK
// 0x86); a good certificate whose device is gone, whose tenant is disabled
// or whose pin does not match is ErrNotAuthorized (0x87); a store that does
// not answer is ErrUnavailable.
//
// An accepted certificate is cached for the TTL, keyed by its serial, and
// the CA per tenant. A hit checks the fingerprint, the validity window, the
// client ID pin and the tenant again, but not the record, so a revoke takes
// effect when the entry expires or Evict(serial) is called; the certificate
// service calls it through the event reactor on every node of a cell.
type Certificates struct {
	store   CertificateStore
	devices DeviceGetter
	tenants TenantGetter
	ttl     time.Duration
	now     func() time.Time

	mu        sync.Mutex
	entries   map[string]*certEntry // by serial
	cas       map[id.TenantID]*caEntry
	lastSweep time.Time

	// evictions counts Evict calls, as in Keysmith: a check that saw it
	// change while it ran does not cache its result.
	evictions uint64
}

// certEntry is what an accepted certificate leaves behind.
type certEntry struct {
	tenantID    id.TenantID
	appID       string
	externalID  string
	deviceID    string
	keyID       string
	pinned      string
	fingerprint [sha256.Size]byte
	notBefore   time.Time
	notAfter    time.Time
	cacheUntil  time.Time
}

// caEntry is a tenant's CA, parsed.
type caEntry struct {
	roots      *x509.CertPool
	cacheUntil time.Time
}

// NewCertificates returns the client certificate authenticator.
func NewCertificates(s CertificateStore, d DeviceGetter, t TenantGetter, opts ...CertificateOption) *Certificates {
	c := &Certificates{
		store:   s,
		devices: d,
		tenants: t,
		ttl:     defaultCacheTTL,
		now:     time.Now,
		entries: make(map[string]*certEntry),
		cas:     make(map[id.TenantID]*caEntry),
	}

	for _, o := range opts {
		o(c)
	}

	return c
}

// Authenticate implements Authenticator.
func (c *Certificates) Authenticate(ctx context.Context, cr Credentials) (*Identity, error) {
	if len(cr.PeerCertificates) == 0 || cr.PeerCertificates[0] == nil {
		return nil, fmt.Errorf("%w: no client certificate", ErrBadCredentials)
	}

	leaf := cr.PeerCertificates[0]
	serial := pki.SerialHex(leaf.SerialNumber)
	sum := sha256.Sum256(leaf.Raw)

	e, ok := c.lookup(serial)
	if !ok || subtle.ConstantTimeCompare(e.fingerprint[:], sum[:]) != 1 {
		var err error

		e, err = c.check(ctx, leaf, serial, sum)
		if err != nil {
			return nil, err
		}
	}

	now := c.now()
	if now.Before(e.notBefore) || !now.Before(e.notAfter) {
		return nil, fmt.Errorf("%w: certificate is outside its validity window", ErrBadCredentials)
	}

	t, err := c.tenants.ResolveTenant(ctx, e.appID, e.externalID)
	if err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return nil, fmt.Errorf("%w: the certificate's tenant is gone", ErrNotAuthorized)
		}

		return nil, fmt.Errorf("%w: resolve tenant: %w", ErrUnavailable, err)
	}

	switch {
	case t.ID != e.tenantID:
		return nil, fmt.Errorf("%w: tenant changed", ErrNotAuthorized)
	case !t.Enabled:
		return nil, fmt.Errorf("%w: tenant is disabled", ErrNotAuthorized)
	case !cr.SkipClientIDPin && e.pinned != "" && e.pinned != cr.ClientID:
		return nil, fmt.Errorf("%w: device is pinned to another client ID", ErrNotAuthorized)
	}

	return &Identity{
		Tenant:        t,
		PrincipalKind: PrincipalKindCertificate,
		PrincipalID:   serial,
		KeyID:         e.keyID,
		Username:      cr.Username,
		DeviceID:      e.deviceID,
		ClientID:      e.pinned,
		ExpiresAt:     e.notAfter,
	}, nil
}

// Evict forgets the cached acceptance of the certificate with this serial
// (lowercase hex), so the next CONNECT with it reads its record again. Call
// it when the certificate is revoked. A check already running when Evict is
// called does not cache its result. Any other string, a keysmith key ID
// say, is ignored, so one eviction func can serve both authenticators.
func (c *Certificates) Evict(serial string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.evictions++
	delete(c.entries, serial)
}

// lookup returns the live cache entry for the serial.
func (c *Certificates) lookup(serial string) (*certEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.entries[serial]
	if !ok {
		return nil, false
	}

	if !c.now().Before(e.cacheUntil) {
		delete(c.entries, serial)

		return nil, false
	}

	return e, true
}

// check runs every check against the stores and caches the result.
func (c *Certificates) check(ctx context.Context, leaf *x509.Certificate, serial string, sum [sha256.Size]byte) (*certEntry, error) {
	c.mu.Lock()
	epoch := c.evictions
	c.mu.Unlock()

	tid, did, err := pki.DeviceOf(leaf)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadCredentials, err)
	}

	roots, err := c.roots(ctx, tid)
	if err != nil {
		return nil, err
	}

	now := c.now()

	if _, err = leaf.Verify(x509.VerifyOptions{
		Roots:       roots,
		CurrentTime: now,
		KeyUsages:   []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		return nil, fmt.Errorf("%w: certificate does not verify against the tenant's CA: %w", ErrBadCredentials, err)
	}

	rec, err := c.store.GetCertificate(ctx, tid, serial)
	if err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return nil, fmt.Errorf("%w: unknown certificate", ErrBadCredentials)
		}

		return nil, fmt.Errorf("%w: look up certificate: %w", ErrUnavailable, err)
	}

	switch {
	case rec.DeviceID != did:
		return nil, fmt.Errorf("%w: certificate was issued to another device", ErrBadCredentials)
	case rec.Revoked():
		return nil, fmt.Errorf("%w: certificate is revoked", ErrBadCredentials)
	case rec.FingerprintSHA256 != hex.EncodeToString(sum[:]):
		return nil, fmt.Errorf("%w: certificate is not the one issued under its serial", ErrBadCredentials)
	}

	dev, err := c.devices.GetDevice(ctx, tid, did)
	if err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return nil, fmt.Errorf("%w: the certificate's device is gone", ErrNotAuthorized)
		}

		return nil, fmt.Errorf("%w: look up device: %w", ErrUnavailable, err)
	}

	t, err := c.tenants.Get(ctx, tid)
	if err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return nil, fmt.Errorf("%w: the certificate's tenant is gone", ErrNotAuthorized)
		}

		return nil, fmt.Errorf("%w: look up tenant: %w", ErrUnavailable, err)
	}

	e := &certEntry{
		tenantID:    tid,
		appID:       t.AppID,
		externalID:  t.ExternalID,
		deviceID:    did.String(),
		keyID:       dev.KeyID,
		pinned:      dev.ClientID,
		fingerprint: sum,
		notBefore:   leaf.NotBefore,
		notAfter:    leaf.NotAfter,
	}

	if ttl := min(c.ttl, leaf.NotAfter.Sub(now)); ttl > 0 {
		e.cacheUntil = now.Add(ttl)
		c.remember(serial, e, epoch)
	}

	return e, nil
}

// roots returns a pool holding the tenant's CA, from the cache when it can.
// A tenant with no CA is bad credentials: nothing it could present is good.
func (c *Certificates) roots(ctx context.Context, tid id.TenantID) (*x509.CertPool, error) {
	now := c.now()

	c.mu.Lock()
	ca, ok := c.cas[tid]
	c.mu.Unlock()

	if ok && now.Before(ca.cacheUntil) {
		return ca.roots, nil
	}

	rec, err := c.store.GetCA(ctx, tid)
	if err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return nil, fmt.Errorf("%w: the tenant has no CA", ErrBadCredentials)
		}

		return nil, fmt.Errorf("%w: look up CA: %w", ErrUnavailable, err)
	}

	cert, err := pki.ParseCertificatePEM(rec.CertificatePEM)
	if err != nil {
		return nil, fmt.Errorf("%w: the tenant's CA does not parse: %w", ErrUnavailable, err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(cert)

	if c.ttl > 0 {
		c.mu.Lock()
		c.cas[tid] = &caEntry{roots: pool, cacheUntil: now.Add(c.ttl)}
		c.mu.Unlock()
	}

	return pool, nil
}

// remember caches an entry, sweeping dead ones at most once per TTL. It
// stores nothing when Evict ran since epoch was read.
func (c *Certificates) remember(serial string, e *certEntry, epoch uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.evictions != epoch {
		return
	}

	now := c.now()

	if now.Sub(c.lastSweep) >= c.ttl {
		for s, old := range c.entries {
			if !now.Before(old.cacheUntil) {
				delete(c.entries, s)
			}
		}

		for t, old := range c.cas {
			if !now.Before(old.cacheUntil) {
				delete(c.cas, t)
			}
		}

		c.lastSweep = now
	}

	c.entries[serial] = e
}

// certFirst sends a CONNECT that presented a client certificate to one
// authenticator and everything else to the other.
type certFirst struct {
	certs Authenticator
	next  Authenticator
}

// WithClientCertificates returns an Authenticator that sends credentials
// carrying a client certificate (Credentials.PeerCertificates) to certs and
// everything else to next, unchanged. A nil certs returns next itself.
//
// A client that presents a certificate is judged by it alone: when certs
// refuses it, its username and password are never tried. That keeps a
// device whose certificate was revoked from falling back to a key it still
// holds.
func WithClientCertificates(certs, next Authenticator) Authenticator {
	if certs == nil {
		return next
	}

	return &certFirst{certs: certs, next: next}
}

// Authenticate implements Authenticator.
func (a *certFirst) Authenticate(ctx context.Context, c Credentials) (*Identity, error) {
	if len(c.PeerCertificates) > 0 {
		return a.certs.Authenticate(ctx, c)
	}

	if a.next == nil {
		return nil, fmt.Errorf("%w: only client certificates are accepted here", ErrBadCredentials)
	}

	return a.next.Authenticate(ctx, c)
}
