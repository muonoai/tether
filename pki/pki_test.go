package pki_test

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
)

var now = time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)

// csrFor returns a PEM CSR signed by key, with a subject and SANs the CA
// must ignore.
func csrFor(t *testing.T, key crypto.Signer) string {
	t.Helper()

	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject:  pkix.Name{CommonName: "evil", Organization: []string{"Other tenant"}},
		DNSNames: []string{"broker.example.com"},
		URIs:     []*url.URL{{Scheme: "urn", Opaque: "tether:tenant:ttnt_x:device:tdev_y"}},
	}, key)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

func ecKey(t *testing.T, curve elliptic.Curve) *ecdsa.PrivateKey {
	t.Helper()

	k, err := ecdsa.GenerateKey(curve, rand.Reader)
	require.NoError(t, err)

	return k
}

func newCA(t *testing.T, tid id.TenantID) (*pki.Authority, string, []byte) {
	t.Helper()

	a, certPEM, keyDER, err := pki.GenerateCA(tid, "", pki.DefaultCAValidity, now)
	require.NoError(t, err)

	return a, certPEM, keyDER
}

func TestGenerateCA_selfSignedP256(t *testing.T) {
	tid := id.NewTenantID()
	a, certPEM, keyDER := newCA(t, tid)

	cert, err := pki.ParseCertificatePEM(certPEM)
	require.NoError(t, err)

	assert.True(t, cert.IsCA)
	assert.True(t, cert.MaxPathLenZero)
	assert.Equal(t, "Tether device CA "+tid.String(), cert.Subject.CommonName)
	assert.Equal(t, x509.ECDSA, cert.PublicKeyAlgorithm)
	assert.Equal(t, elliptic.P256(), cert.PublicKey.(*ecdsa.PublicKey).Curve)
	assert.NotZero(t, cert.KeyUsage&x509.KeyUsageCertSign)
	assert.NotZero(t, cert.KeyUsage&x509.KeyUsageCRLSign)
	assert.Equal(t, now.Add(-pki.Backdate), cert.NotBefore)
	assert.Equal(t, now.Add(pki.DefaultCAValidity), cert.NotAfter)
	require.NoError(t, cert.CheckSignatureFrom(cert))
	assert.Equal(t, a.Cert.Raw, cert.Raw)

	loaded, err := pki.LoadAuthority(certPEM, keyDER)
	require.NoError(t, err)
	assert.Equal(t, cert.Raw, loaded.Cert.Raw)

	_, _, _, err = pki.GenerateCA(tid, "x", 0, now)
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

func TestLoadAuthority_mismatchedKey(t *testing.T) {
	_, certPEM, _ := newCA(t, id.NewTenantID())
	_, _, otherKey := newCA(t, id.NewTenantID())

	_, err := pki.LoadAuthority(certPEM, otherKey)
	require.Error(t, err)
}

func TestIssue_profile(t *testing.T) {
	tid, did := id.NewTenantID(), id.NewDeviceID()
	a, _, _ := newCA(t, tid)

	csr, err := pki.ParseCSR(csrFor(t, ecKey(t, elliptic.P256())))
	require.NoError(t, err)

	got, err := a.Issue(pki.Leaf{
		TenantID: tid, DeviceID: did, CommonName: "hub-1", PublicKey: csr.PublicKey,
		NotBefore: now.Add(-pki.Backdate), NotAfter: now.Add(pki.DefaultValidity),
	})
	require.NoError(t, err)

	c := got.Cert
	assert.Equal(t, "hub-1", c.Subject.CommonName)
	assert.Empty(t, c.Subject.Organization, "the CSR's subject is ignored")
	assert.Empty(t, c.DNSNames, "the CSR's SANs are ignored")
	require.Len(t, c.URIs, 1)
	assert.Equal(t, "urn:tether:tenant:"+tid.String()+":device:"+did.String(), c.URIs[0].String())
	assert.Equal(t, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, c.ExtKeyUsage)
	assert.Equal(t, x509.KeyUsageDigitalSignature, c.KeyUsage)
	assert.False(t, c.IsCA)
	assert.Len(t, got.Serial, 32)
	assert.Equal(t, got.Serial, pki.SerialHex(c.SerialNumber))
	require.NoError(t, pki.CheckSerial(got.Serial))
	assert.Equal(t, now.Add(pki.DefaultValidity), c.NotAfter)

	pool := x509.NewCertPool()
	pool.AddCert(a.Cert)

	_, err = c.Verify(x509.VerifyOptions{Roots: pool, CurrentTime: now, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}})
	require.NoError(t, err)

	gotTenant, gotDevice, err := pki.DeviceOf(c)
	require.NoError(t, err)
	assert.Equal(t, tid, gotTenant)
	assert.Equal(t, did, gotDevice)

	assert.Len(t, pki.Fingerprint(got.DER), 64)
}

// Serials are random: two issues never share one.
func TestIssue_serialsDiffer(t *testing.T) {
	tid := id.NewTenantID()
	a, _, _ := newCA(t, tid)
	key := ecKey(t, elliptic.P256())

	seen := map[string]bool{}

	for range 20 {
		got, err := a.Issue(pki.Leaf{
			TenantID: tid, DeviceID: id.NewDeviceID(), CommonName: "d", PublicKey: key.Public(),
			NotBefore: now, NotAfter: now.Add(time.Hour),
		})
		require.NoError(t, err)
		assert.False(t, seen[got.Serial])
		seen[got.Serial] = true
	}
}

// A leaf never outlives its CA.
func TestIssue_capsAtCAExpiry(t *testing.T) {
	tid := id.NewTenantID()
	a, _, _, err := pki.GenerateCA(tid, "short", time.Hour, now)
	require.NoError(t, err)

	got, err := a.Issue(pki.Leaf{
		TenantID: tid, DeviceID: id.NewDeviceID(), CommonName: "d", PublicKey: ecKey(t, elliptic.P256()).Public(),
		NotBefore: now, NotAfter: now.Add(48 * time.Hour),
	})
	require.NoError(t, err)
	assert.Equal(t, a.Cert.NotAfter, got.Cert.NotAfter)

	_, err = a.Issue(pki.Leaf{
		TenantID: tid, DeviceID: id.NewDeviceID(), CommonName: "d", PublicKey: ecKey(t, elliptic.P256()).Public(),
		NotBefore: now.Add(2 * time.Hour), NotAfter: now.Add(48 * time.Hour),
	})
	require.ErrorIs(t, err, tether.ErrInvalidInput, "a CA past its end issues nothing")
}

func TestParseCSR_keys(t *testing.T) {
	rsa2048, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	rsa1024, err := rsa.GenerateKey(rand.Reader, 1024)
	require.NoError(t, err)

	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)

	tests := []struct {
		name string
		key  crypto.Signer
		ok   bool
	}{
		{"ecdsa p256", ecKey(t, elliptic.P256()), true},
		{"ecdsa p384", ecKey(t, elliptic.P384()), true},
		{"ecdsa p521", ecKey(t, elliptic.P521()), false},
		{"ed25519", edKey, true},
		{"rsa 2048", rsa2048, true},
		{"rsa 1024", rsa1024, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pki.ParseCSR(csrFor(t, tt.key))
			if tt.ok {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, tether.ErrInvalidInput)
		})
	}
}

func TestParseCSR_rejectsBadInput(t *testing.T) {
	good := csrFor(t, ecKey(t, elliptic.P256()))
	block, _ := pem.Decode([]byte(good))

	// Flip a byte of the signature, the last bytes of the DER.
	tampered := append([]byte(nil), block.Bytes...)
	tampered[len(tampered)-2] ^= 0xff

	tests := map[string]string{
		"empty":       "",
		"not pem":     "hello",
		"certificate": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: block.Bytes})),
		"garbage der": string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: []byte{1, 2, 3}})),
		"bad sig":     string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: tampered})),
	}

	for name, in := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := pki.ParseCSR(in)
			require.ErrorIs(t, err, tether.ErrInvalidInput)
		})
	}
}

func TestCRL_listsRevokedSerials(t *testing.T) {
	tid := id.NewTenantID()
	a, _, _ := newCA(t, tid)

	_, s1, err := pki.NewSerial()
	require.NoError(t, err)

	at := now.Add(-time.Hour)
	revoked := []*pki.Certificate{
		{Serial: s1, RevokedAt: &at},
		{Serial: "0abc"}, // not revoked: left out
	}

	raw, err := a.CRL(revoked, now)
	require.NoError(t, err)

	block, _ := pem.Decode(raw)
	require.NotNil(t, block)
	assert.Equal(t, "X509 CRL", block.Type)

	crl, err := x509.ParseRevocationList(block.Bytes)
	require.NoError(t, err)
	require.NoError(t, crl.CheckSignatureFrom(a.Cert))
	require.Len(t, crl.RevokedCertificateEntries, 1)

	want, _ := new(big.Int).SetString(s1, 16)
	assert.Equal(t, 0, want.Cmp(crl.RevokedCertificateEntries[0].SerialNumber))
	assert.Equal(t, at, crl.RevokedCertificateEntries[0].RevocationTime)
	assert.Equal(t, now.Add(pki.CRLValidity), crl.NextUpdate)
}

func TestSealer(t *testing.T) {
	key := make([]byte, pki.KeySize)
	_, err := rand.Read(key)
	require.NoError(t, err)

	s, err := pki.NewSealer(key)
	require.NoError(t, err)

	tid := id.NewTenantID()
	sealed, err := s.Seal(tid, []byte("ca key"))
	require.NoError(t, err)
	assert.NotContains(t, string(sealed), "ca key")

	plain, err := s.Open(tid, sealed)
	require.NoError(t, err)
	assert.Equal(t, "ca key", string(plain))

	_, err = s.Open(id.NewTenantID(), sealed)
	require.ErrorIs(t, err, pki.ErrUnseal, "another tenant's row does not open it")

	other := make([]byte, pki.KeySize)
	_, err = rand.Read(other)
	require.NoError(t, err)

	s2, err := pki.NewSealer(other)
	require.NoError(t, err)

	_, err = s2.Open(tid, sealed)
	require.ErrorIs(t, err, pki.ErrUnseal, "another key does not open it")

	tampered := append([]byte(nil), sealed...)
	tampered[len(tampered)-1] ^= 1
	_, err = s.Open(tid, tampered)
	require.ErrorIs(t, err, pki.ErrUnseal)

	_, err = s.Open(tid, []byte{1, 2})
	require.ErrorIs(t, err, pki.ErrUnseal)

	_, err = pki.NewSealer([]byte("short"))
	require.Error(t, err)
}

func TestDeviceOf(t *testing.T) {
	tid, did := id.NewTenantID(), id.NewDeviceID()
	good := pki.DeviceURI(tid, did)

	tests := []struct {
		name string
		uris []*url.URL
		ok   bool
	}{
		{"one", []*url.URL{good}, true},
		{"with another uri", []*url.URL{{Scheme: "https", Host: "example.com"}, good}, true},
		{"none", nil, false},
		{"two", []*url.URL{good, pki.DeviceURI(tid, id.NewDeviceID())}, false},
		{"bad tenant", []*url.URL{{Scheme: "urn", Opaque: "tether:tenant:tdev_x:device:" + did.String()}}, false},
		{"no device part", []*url.URL{{Scheme: "urn", Opaque: "tether:tenant:" + tid.String()}}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gt, gd, err := pki.DeviceOf(&x509.Certificate{URIs: tt.uris})
			if !tt.ok {
				require.ErrorIs(t, err, pki.ErrNoDevice)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tid, gt)
			assert.Equal(t, did, gd)
		})
	}
}

func TestCheckSerial(t *testing.T) {
	require.NoError(t, pki.CheckSerial("0a"))
	require.NoError(t, pki.CheckSerial(strings.Repeat("f", 40)))
	require.Error(t, pki.CheckSerial(""))
	require.Error(t, pki.CheckSerial(strings.Repeat("f", 41)))
	require.Error(t, pki.CheckSerial("0A"))
	require.Error(t, pki.CheckSerial("xyz"))
	assert.Equal(t, "0abc", pki.NormalizeSerial(" 0ABC "))
}

func TestConfig_Validate(t *testing.T) {
	key := base64.StdEncoding.EncodeToString(make([]byte, pki.KeySize))

	tests := []struct {
		name string
		cfg  pki.Config
		ok   bool
	}{
		{"off needs nothing", pki.Config{}, true},
		{"on with key", pki.Config{Enabled: true, EncryptionKey: key}, true},
		{"key with newline", pki.Config{Enabled: true, EncryptionKey: key + "\n"}, true},
		{"no key", pki.Config{Enabled: true}, false},
		{"short key", pki.Config{Enabled: true, EncryptionKey: base64.StdEncoding.EncodeToString([]byte("short"))}, false},
		{"not base64", pki.Config{Enabled: true, EncryptionKey: "!!"}, false},
		{"negative", pki.Config{Enabled: true, EncryptionKey: key, CAValidity: -time.Hour}, false},
		{"default over max", pki.Config{Enabled: true, EncryptionKey: key, DefaultValidity: 48 * time.Hour, MaxValidity: time.Hour}, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}

	d := pki.Config{}.WithDefaults()
	assert.Equal(t, pki.DefaultCAValidity, d.CAValidity)
	assert.Equal(t, pki.DefaultValidity, d.DefaultValidity)
	assert.Equal(t, pki.DefaultMaxValidity, d.MaxValidity)
}

func TestRecordValidate(t *testing.T) {
	c := &pki.Certificate{
		Serial: "0abc", TenantID: id.NewTenantID(), DeviceID: id.NewDeviceID(),
		FingerprintSHA256: "ff", NotBefore: now, NotAfter: now.Add(time.Hour),
	}
	require.NoError(t, c.Validate())

	bad := *c
	bad.Serial = "XYZ"
	require.Error(t, bad.Validate())

	var nilCA *pki.CA
	require.Error(t, nilCA.Validate())
	require.Error(t, (&pki.CA{TenantID: id.NewTenantID(), CertificatePEM: "x"}).Validate())
}
