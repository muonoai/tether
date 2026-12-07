package service_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/service"
)

// invalidations records what Certificates tells its Invalidator.
type invalidations struct {
	mu    sync.Mutex
	calls []invalidation
}

type invalidation struct {
	ID         string
	Disconnect bool
}

func (i *invalidations) KeyInvalidated(_ context.Context, keyID string, disconnect bool) {
	i.mu.Lock()
	defer i.mu.Unlock()

	i.calls = append(i.calls, invalidation{keyID, disconnect})
}

func (i *invalidations) all() []invalidation {
	i.mu.Lock()
	defer i.mu.Unlock()

	return append([]invalidation(nil), i.calls...)
}

func testCertsConfig(t *testing.T) pki.Config {
	t.Helper()

	key := make([]byte, pki.KeySize)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return pki.Config{EncryptionKey: base64.StdEncoding.EncodeToString(key)}
}

type certSvcEnv struct {
	*devEnv
	certs *service.Certificates
	inv   *invalidations
}

func newCertSvcEnv(t *testing.T) *certSvcEnv {
	t.Helper()

	e := newDevEnv(t)
	inv := &invalidations{}

	certs, err := service.NewCertificates(e.st, e.tenants, testCertsConfig(t), service.WithInvalidator(inv))
	require.NoError(t, err)

	e.devices = service.NewDevices(e.st, e.tenants, e.keys, e.roles, service.WithCertificates(certs))

	return &certSvcEnv{devEnv: e, certs: certs, inv: inv}
}

func testCSR(t *testing.T) string {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

func TestNewCertificates_needsAKey(t *testing.T) {
	e := newDevEnv(t)

	_, err := service.NewCertificates(e.st, e.tenants, pki.Config{})
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

func TestCertificates_CA(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	_, err := e.certs.GetCA(ctx, e.tenant.ID)
	require.ErrorIs(t, err, tether.ErrNotFound)

	ca, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{CommonName: "Acme hubs", Validity: 24 * time.Hour})
	require.NoError(t, err)
	assert.Equal(t, e.tenant.ID, ca.TenantID)
	assert.Len(t, ca.FingerprintSHA256, 64)
	assert.WithinDuration(t, time.Now().Add(24*time.Hour), ca.NotAfter, time.Minute)

	cert, err := pki.ParseCertificatePEM(ca.CertificatePEM)
	require.NoError(t, err)
	assert.Equal(t, "Acme hubs", cert.Subject.CommonName)

	got, err := e.certs.GetCA(ctx, e.tenant.ID)
	require.NoError(t, err)
	assert.Equal(t, ca, got)

	_, err = e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.ErrorIs(t, err, tether.ErrConflict)

	// The key is stored sealed, not as the PKCS #8 DER.
	rec, err := e.st.GetCA(ctx, e.tenant.ID)
	require.NoError(t, err)
	_, perr := x509.ParsePKCS8PrivateKey(rec.EncryptedKey)
	require.Error(t, perr)

	_, err = e.certs.CreateCA(ctx, id.NewTenantID(), service.CreateCAInput{})
	require.ErrorIs(t, err, tether.ErrNotFound)

	for name, in := range map[string]service.CreateCAInput{
		"negative": {Validity: -time.Hour},
		"too long": {CommonName: strings.Repeat("x", 65)},
		"control":  {CommonName: "a\nb"},
	} {
		_, err := e.certs.CreateCA(ctx, e.tenant.ID, in)
		require.ErrorIs(t, err, tether.ErrInvalidInput, name)
	}
}

func TestCertificates_issue(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	creds := e.provision(t, service.ProvisionInput{Name: "hub", ClientID: "cpdv_hub1"})
	d := creds.Device

	_, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
	require.ErrorIs(t, err, tether.ErrConflict, "no CA yet")

	ca, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	got, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
	require.NoError(t, err)

	assert.Equal(t, d.ID, got.DeviceID)
	assert.Equal(t, "cpdv_hub1", got.ClientID)
	assert.Equal(t, ca.CertificatePEM, got.CAPEM)
	assert.Equal(t, got.CertificatePEM+got.CAPEM, got.ChainPEM)
	assert.WithinDuration(t, time.Now().Add(pki.DefaultValidity), got.NotAfter, time.Minute)

	leaf, err := pki.ParseCertificatePEM(got.CertificatePEM)
	require.NoError(t, err)
	assert.Equal(t, "cpdv_hub1", leaf.Subject.CommonName)
	assert.Equal(t, got.Serial, pki.SerialHex(leaf.SerialNumber))
	assert.Equal(t, got.FingerprintSHA256, pki.Fingerprint(leaf.Raw))

	rec, err := e.st.GetCertificate(ctx, e.tenant.ID, got.Serial)
	require.NoError(t, err)
	assert.Equal(t, d.ID, rec.DeviceID)
	assert.Equal(t, got.FingerprintSHA256, rec.FingerprintSHA256)

	stored, err := e.devices.Get(ctx, e.tenant.ID, d.ID)
	require.NoError(t, err)
	assert.False(t, stored.CertRequired, "require_cert was not asked for")

	// A validity over the cap is cut to it.
	long, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t), Validity: 10 * pki.DefaultMaxValidity})
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(pki.DefaultMaxValidity), long.NotAfter, time.Minute)

	list, err := e.certs.List(ctx, e.tenant.ID, d.ID)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assert.Equal(t, got.Serial, list[0].Serial)

	_, err = e.certs.Issue(ctx, e.tenant.ID, id.NewDeviceID(), service.IssueInput{CSRPEM: testCSR(t)})
	require.ErrorIs(t, err, tether.ErrNotFound)

	_, err = e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: "junk"})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t), Validity: -time.Hour})
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = e.certs.List(ctx, e.tenant.ID, id.NewDeviceID())
	require.ErrorIs(t, err, tether.ErrNotFound)
}

// An unpinned device's certificate is named by its device ID.
func TestCertificates_issueUnpinned(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	d := e.provision(t, service.ProvisionInput{Name: "hub"}).Device

	_, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	got, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
	require.NoError(t, err)
	assert.Equal(t, d.ID.String(), got.ClientID)
}

func TestCertificates_requireCert(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	d := e.provision(t, service.ProvisionInput{Name: "hub", ClientID: "hub-1"}).Device

	_, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	_, err = e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t), RequireCert: true})
	require.NoError(t, err)

	stored, err := e.devices.Get(ctx, e.tenant.ID, d.ID)
	require.NoError(t, err)
	assert.True(t, stored.CertRequired)
	assert.Equal(t, []invalidation{{d.KeyID, true}}, e.inv.all(), "the key's connections close and its cache entry goes")

	off, err := e.certs.SetCertRequired(ctx, e.tenant.ID, d.ID, false)
	require.NoError(t, err)
	assert.False(t, off.CertRequired)
	assert.Equal(t, invalidation{d.KeyID, false}, e.inv.all()[1], "turning it off evicts without disconnecting")

	_, err = e.certs.SetCertRequired(ctx, e.tenant.ID, id.NewDeviceID(), true)
	require.ErrorIs(t, err, tether.ErrNotFound)
}

func TestCertificates_revokeAndCRL(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	d := e.provision(t, service.ProvisionInput{Name: "hub"}).Device

	_, err := e.certs.CRL(ctx, e.tenant.ID)
	require.ErrorIs(t, err, tether.ErrNotFound, "no CA, no CRL")

	_, err = e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	got, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
	require.NoError(t, err)

	rec, err := e.certs.Revoke(ctx, e.tenant.ID, strings.ToUpper(got.Serial), "lost")
	require.NoError(t, err)
	require.NotNil(t, rec.RevokedAt)
	assert.Equal(t, "lost", rec.RevokedReason)
	assert.Equal(t, []invalidation{{got.Serial, true}}, e.inv.all())

	again, err := e.certs.Revoke(ctx, e.tenant.ID, got.Serial, "twice")
	require.NoError(t, err)
	assert.Equal(t, "lost", again.RevokedReason)

	raw, err := e.certs.CRL(ctx, e.tenant.ID)
	require.NoError(t, err)

	block, _ := pem.Decode(raw)
	require.NotNil(t, block)

	crl, err := x509.ParseRevocationList(block.Bytes)
	require.NoError(t, err)
	require.Len(t, crl.RevokedCertificateEntries, 1)
	assert.Equal(t, got.Serial, pki.SerialHex(crl.RevokedCertificateEntries[0].SerialNumber))

	ca, err := e.certs.GetCA(ctx, e.tenant.ID)
	require.NoError(t, err)

	caCert, err := pki.ParseCertificatePEM(ca.CertificatePEM)
	require.NoError(t, err)
	require.NoError(t, crl.CheckSignatureFrom(caCert))

	_, err = e.certs.Revoke(ctx, e.tenant.ID, "zz", "x")
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	_, err = e.certs.Revoke(ctx, e.tenant.ID, strings.Repeat("a", 32), "x")
	require.ErrorIs(t, err, tether.ErrNotFound)

	_, err = e.certs.Revoke(ctx, e.tenant.ID, got.Serial, strings.Repeat("x", 513))
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

// A CA sealed under one key does not sign under another.
func TestCertificates_wrongKeyCannotSign(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	d := e.provision(t, service.ProvisionInput{Name: "hub"}).Device

	_, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	other, err := service.NewCertificates(e.st, e.tenants, testCertsConfig(t))
	require.NoError(t, err)

	_, err = other.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
	require.ErrorIs(t, err, pki.ErrUnseal)

	_, err = other.GetCA(ctx, e.tenant.ID)
	require.NoError(t, err, "reading the CA certificate needs no key")
}

// Revoking or deleting a device revokes its certificates.
func TestCertificates_deviceRevokeAndDelete(t *testing.T) {
	e := newCertSvcEnv(t)
	ctx := t.Context()

	_, err := e.certs.CreateCA(ctx, e.tenant.ID, service.CreateCAInput{})
	require.NoError(t, err)

	for _, del := range []bool{false, true} {
		d := e.provision(t, service.ProvisionInput{Name: "hub"}).Device

		got, err := e.certs.Issue(ctx, e.tenant.ID, d.ID, service.IssueInput{CSRPEM: testCSR(t)})
		require.NoError(t, err)

		if del {
			require.NoError(t, e.devices.Delete(ctx, e.tenant.ID, d.ID))
		} else {
			require.NoError(t, e.devices.Revoke(ctx, e.tenant.ID, d.ID, "stolen"))
		}

		rec, err := e.st.GetCertificate(ctx, e.tenant.ID, got.Serial)
		require.NoError(t, err)
		assert.True(t, rec.Revoked(), "delete=%v", del)
		assert.Contains(t, e.inv.all(), invalidation{got.Serial, true})
	}
}
