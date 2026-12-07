package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/store"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
)

// countingCerts counts certificate record reads and can fail them.
type countingCerts struct {
	store.Store
	reads atomic.Int32
	fail  atomic.Bool
}

func (c *countingCerts) GetCertificate(ctx context.Context, tenantID id.TenantID, serial string) (*pki.Certificate, error) {
	c.reads.Add(1)

	if c.fail.Load() {
		return nil, errors.New("database down")
	}

	return c.Store.GetCertificate(ctx, tenantID, serial)
}

type certEnv struct {
	st      *countingCerts
	tenants *service.Tenants
	tenant  *tenant.Tenant
	device  *device.Device
	ca      *pki.Authority
	caKey   *ecdsa.PrivateKey
	auth    *Certificates
	clock   time.Time
}

// newCertEnv builds a tenant with a CA and a device pinned to "hub-1".
func newCertEnv(t *testing.T, opts ...CertificateOption) *certEnv {
	t.Helper()

	mem := memory.New()
	t.Cleanup(func() { _ = mem.Close() })

	st := &countingCerts{Store: mem}
	tenants := service.NewTenants(st)

	tn, err := tenants.Create(t.Context(), service.CreateTenantInput{AppID: testApp, ExternalID: testOrg, Name: "Acme"})
	require.NoError(t, err)

	e := &certEnv{st: st, tenants: tenants, tenant: tn, clock: time.Now().UTC().Truncate(time.Second)}
	e.ca, e.caKey = e.newCA(t, tn.ID)

	e.device = &device.Device{ID: id.NewDeviceID(), TenantID: tn.ID, Name: "hub", KeyID: "akey_hub", ClientID: "hub-1"}
	require.NoError(t, st.CreateDevice(t.Context(), e.device))

	e.auth = NewCertificates(st, st, tenants, opts...)
	e.auth.now = func() time.Time { return e.clock }

	return e
}

// newCA makes and stores a CA for the tenant and returns it with its key.
func (e *certEnv) newCA(t *testing.T, tid id.TenantID) (*pki.Authority, *ecdsa.PrivateKey) {
	t.Helper()

	a, certPEM, keyDER, err := pki.GenerateCA(tid, "", pki.DefaultCAValidity, e.clock)
	require.NoError(t, err)
	require.NoError(t, e.st.CreateCA(t.Context(), &pki.CA{TenantID: tid, CertificatePEM: certPEM, EncryptedKey: keyDER}))

	k, err := x509.ParsePKCS8PrivateKey(keyDER)
	require.NoError(t, err)

	return a, k.(*ecdsa.PrivateKey)
}

// issue signs a leaf for the device with ca, valid for an hour, and
// records it.
func (e *certEnv) issue(t *testing.T, ca *pki.Authority, deviceID id.DeviceID) *x509.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	got, err := ca.Issue(pki.Leaf{
		TenantID: e.tenant.ID, DeviceID: deviceID, CommonName: "hub-1", PublicKey: key.Public(),
		NotBefore: e.clock.Add(-pki.Backdate), NotAfter: e.clock.Add(time.Hour),
	})
	require.NoError(t, err)

	require.NoError(t, e.st.CreateCertificate(t.Context(), &pki.Certificate{
		Serial: got.Serial, TenantID: e.tenant.ID, DeviceID: deviceID, FingerprintSHA256: pki.Fingerprint(got.DER),
		NotBefore: got.Cert.NotBefore, NotAfter: got.Cert.NotAfter,
	}))

	return got.Cert
}

func certCreds(leaf *x509.Certificate) Credentials {
	return Credentials{ClientID: "hub-1", PeerCertificates: []*x509.Certificate{leaf}}
}

func TestCertificates_accepts(t *testing.T) {
	e := newCertEnv(t)
	leaf := e.issue(t, e.ca, e.device.ID)

	ident, err := e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.NoError(t, err)

	assert.Equal(t, e.tenant.ID, ident.Tenant.ID)
	assert.Equal(t, PrincipalKindCertificate, ident.PrincipalKind)
	assert.Equal(t, pki.SerialHex(leaf.SerialNumber), ident.PrincipalID)
	assert.Equal(t, "akey_hub", ident.KeyID, "the device's key holds its roles")
	assert.Equal(t, e.device.ID.String(), ident.DeviceID)
	assert.Equal(t, "hub-1", ident.ClientID)
	assert.Equal(t, leaf.NotAfter, ident.ExpiresAt)
}

func TestCertificates_refusals(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, e *certEnv) Credentials
		want  error
	}{
		{"no certificate", func(*testing.T, *certEnv) Credentials {
			return Credentials{ClientID: "hub-1"}
		}, ErrBadCredentials},
		{"unknown serial", func(t *testing.T, e *certEnv) Credentials {
			key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
			require.NoError(t, err)

			got, err := e.ca.Issue(pki.Leaf{
				TenantID: e.tenant.ID, DeviceID: e.device.ID, CommonName: "hub-1", PublicKey: key.Public(),
				NotBefore: e.clock.Add(-time.Minute), NotAfter: e.clock.Add(time.Hour),
			})
			require.NoError(t, err)

			return certCreds(got.Cert)
		}, ErrBadCredentials},
		{"revoked", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)
			_, err := e.st.RevokeCertificate(t.Context(), e.tenant.ID, pki.SerialHex(leaf.SerialNumber), "lost", e.clock)
			require.NoError(t, err)

			return certCreds(leaf)
		}, ErrBadCredentials},
		{"another tenant's CA", func(t *testing.T, e *certEnv) Credentials {
			// Its URI names this tenant, but this tenant's CA did not sign it.
			other, _ := e.newCA(t, id.NewTenantID())

			return certCreds(e.issue(t, other, e.device.ID))
		}, ErrBadCredentials},
		{"tenant without a CA", func(t *testing.T, e *certEnv) Credentials {
			tn, err := e.tenants.Create(t.Context(), service.CreateTenantInput{AppID: testApp, ExternalID: "aorg_2", Name: "B"})
			require.NoError(t, err)

			leaf := e.issue(t, e.ca, e.device.ID)
			forged := *leaf
			forged.URIs = []*url.URL{pki.DeviceURI(tn.ID, e.device.ID)}

			return certCreds(&forged)
		}, ErrBadCredentials},
		{"no device uri", func(t *testing.T, e *certEnv) Credentials {
			return certCreds(e.sign(t, nil, x509.ExtKeyUsageClientAuth, e.newSerial(t)))
		}, ErrBadCredentials},
		{"server auth only", func(t *testing.T, e *certEnv) Credentials {
			return certCreds(e.sign(t, pki.DeviceURI(e.tenant.ID, e.device.ID), x509.ExtKeyUsageServerAuth, e.newSerial(t)))
		}, ErrBadCredentials},
		{"same serial, other certificate", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)

			return certCreds(e.sign(t, pki.DeviceURI(e.tenant.ID, e.device.ID), x509.ExtKeyUsageClientAuth, leaf.SerialNumber))
		}, ErrBadCredentials},
		{"issued to another device", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)

			return certCreds(e.sign(t, pki.DeviceURI(e.tenant.ID, id.NewDeviceID()), x509.ExtKeyUsageClientAuth, leaf.SerialNumber))
		}, ErrBadCredentials},
		{"expired", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)
			e.clock = e.clock.Add(2 * time.Hour)

			return certCreds(leaf)
		}, ErrBadCredentials},
		{"pinned to another client ID", func(t *testing.T, e *certEnv) Credentials {
			c := certCreds(e.issue(t, e.ca, e.device.ID))
			c.ClientID = "hub-2"

			return c
		}, ErrNotAuthorized},
		{"device gone", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)
			require.NoError(t, e.st.DeleteDevice(t.Context(), e.tenant.ID, e.device.ID))

			return certCreds(leaf)
		}, ErrNotAuthorized},
		{"tenant disabled", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)
			off := false
			_, err := e.tenants.Update(t.Context(), e.tenant.ID, service.UpdateTenantInput{Enabled: &off})
			require.NoError(t, err)

			return certCreds(leaf)
		}, ErrNotAuthorized},
		{"record store down", func(t *testing.T, e *certEnv) Credentials {
			leaf := e.issue(t, e.ca, e.device.ID)
			e.st.fail.Store(true)

			return certCreds(leaf)
		}, ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e := newCertEnv(t)
			_, err := e.auth.Authenticate(t.Context(), tt.setup(t, e))
			require.ErrorIs(t, err, tt.want)
		})
	}
}

func TestCertificates_skipClientIDPin(t *testing.T) {
	e := newCertEnv(t)

	c := certCreds(e.issue(t, e.ca, e.device.ID))
	c.ClientID = ""
	c.SkipClientIDPin = true

	_, err := e.auth.Authenticate(t.Context(), c)
	require.NoError(t, err)
}

// A cache hit reads no record, so a revoke shows only after Evict; the next
// CONNECT then reads the record and is refused.
func TestCertificates_cacheAndEvict(t *testing.T) {
	e := newCertEnv(t)
	leaf := e.issue(t, e.ca, e.device.ID)
	serial := pki.SerialHex(leaf.SerialNumber)

	for range 3 {
		_, err := e.auth.Authenticate(t.Context(), certCreds(leaf))
		require.NoError(t, err)
	}

	assert.Equal(t, int32(1), e.st.reads.Load(), "one record read for three CONNECTs")

	_, err := e.st.RevokeCertificate(t.Context(), e.tenant.ID, serial, "lost", e.clock)
	require.NoError(t, err)

	_, err = e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.NoError(t, err, "still cached")

	e.auth.Evict("akey_hub") // a key ID evicts nothing here
	_, err = e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.NoError(t, err)

	e.auth.Evict(serial)

	_, err = e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.ErrorIs(t, err, ErrBadCredentials)
}

// A cache hit still checks the tenant, the pin and the window.
func TestCertificates_cacheHitChecksLiveState(t *testing.T) {
	e := newCertEnv(t)
	leaf := e.issue(t, e.ca, e.device.ID)

	_, err := e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.NoError(t, err)

	c := certCreds(leaf)
	c.ClientID = "hub-2"
	_, err = e.auth.Authenticate(t.Context(), c)
	require.ErrorIs(t, err, ErrNotAuthorized)

	off := false
	_, err = e.tenants.Update(t.Context(), e.tenant.ID, service.UpdateTenantInput{Enabled: &off})
	require.NoError(t, err)

	_, err = e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.ErrorIs(t, err, ErrNotAuthorized)

	on := true
	_, err = e.tenants.Update(t.Context(), e.tenant.ID, service.UpdateTenantInput{Enabled: &on})
	require.NoError(t, err)

	e.clock = leaf.NotAfter
	_, err = e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.ErrorIs(t, err, ErrBadCredentials, "a certificate is over at its NotAfter")
}

func TestCertificates_zeroTTLReadsEveryTime(t *testing.T) {
	e := newCertEnv(t, WithCertificateCacheTTL(0))
	leaf := e.issue(t, e.ca, e.device.ID)

	for range 2 {
		_, err := e.auth.Authenticate(t.Context(), certCreds(leaf))
		require.NoError(t, err)
	}

	assert.Equal(t, int32(2), e.st.reads.Load())
}

// An Evict that lands while a check runs keeps that check's result out of
// the cache, so a revoke can never be undone by a CONNECT that started
// before it.
func TestCertificates_evictDuringCheckIsNotUndone(t *testing.T) {
	e := newCertEnv(t)
	leaf := e.issue(t, e.ca, e.device.ID)
	serial := pki.SerialHex(leaf.SerialNumber)

	e.auth.now = func() time.Time {
		// The first clock read inside check is after the epoch was taken.
		e.auth.mu.Lock()
		e.auth.evictions++
		e.auth.mu.Unlock()

		return e.clock
	}

	_, err := e.auth.Authenticate(t.Context(), certCreds(leaf))
	require.NoError(t, err)

	e.auth.now = func() time.Time { return e.clock }

	_, ok := e.auth.lookup(serial)
	assert.False(t, ok)
}

// sign makes a certificate with the tenant CA's key directly, outside
// pki's profile, to test what the authenticator does with one.
func (e *certEnv) sign(t *testing.T, uri *url.URL, eku x509.ExtKeyUsage, serial *big.Int) *x509.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "hub-1"},
		NotBefore:    e.clock.Add(-time.Minute),
		NotAfter:     e.clock.Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{eku},
	}

	if uri != nil {
		tmpl.URIs = []*url.URL{uri}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, e.ca.Cert, key.Public(), e.caKey)
	require.NoError(t, err)

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	return cert
}

func (e *certEnv) newSerial(t *testing.T) *big.Int {
	t.Helper()

	n, _, err := pki.NewSerial()
	require.NoError(t, err)

	return n
}

// fixedAuth answers with a fixed principal.
type fixedAuth string

func (f fixedAuth) Authenticate(context.Context, Credentials) (*Identity, error) {
	return &Identity{PrincipalID: string(f)}, nil
}

func TestWithClientCertificates(t *testing.T) {
	a := WithClientCertificates(fixedAuth("cert"), fixedAuth("key"))

	got, err := a.Authenticate(t.Context(), Credentials{PeerCertificates: []*x509.Certificate{{}}})
	require.NoError(t, err)
	assert.Equal(t, "cert", got.PrincipalID)

	got, err = a.Authenticate(t.Context(), Credentials{Username: "akey_1", Password: []byte("x")})
	require.NoError(t, err)
	assert.Equal(t, "key", got.PrincipalID)

	assert.Equal(t, fixedAuth("key"), WithClientCertificates(nil, fixedAuth("key")))

	_, err = WithClientCertificates(fixedAuth("cert"), nil).Authenticate(t.Context(), Credentials{Username: "u"})
	require.ErrorIs(t, err, ErrBadCredentials)
}

// A device that requires a certificate is refused its key, and a cached
// validation stops counting once Evict runs (the certificate service does it
// when it sets the flag).
func TestKeysmith_certRequired(t *testing.T) {
	e := newEnv(t)

	_, err := e.auth.Authenticate(t.Context(), e.creds())
	require.NoError(t, err)

	_, err = e.st.SetCertRequired(t.Context(), e.tenant.ID, e.device.ID, true)
	require.NoError(t, err)

	e.auth.Evict(e.keyID.String())

	_, err = e.auth.Authenticate(t.Context(), e.creds())
	require.ErrorIs(t, err, ErrNotAuthorized)

	c := e.creds()
	c.SkipClientIDPin = true
	_, err = e.auth.Authenticate(t.Context(), c)
	require.ErrorIs(t, err, ErrNotAuthorized, "the HTTP publish path is refused too")

	_, err = e.st.SetCertRequired(t.Context(), e.tenant.ID, e.device.ID, false)
	require.NoError(t, err)

	e.auth.Evict(e.keyID.String())

	ident, err := e.auth.Authenticate(t.Context(), e.creds())
	require.NoError(t, err)
	assert.Equal(t, e.keyID.String(), ident.KeyID)
}
