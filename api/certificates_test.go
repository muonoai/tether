package api_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/api"
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/pki"
)

func testCertsConfig(t *testing.T) pki.Config {
	t.Helper()

	key := make([]byte, pki.KeySize)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return pki.Config{Enabled: true, EncryptionKey: base64.StdEncoding.EncodeToString(key)}
}

func newCSR(t *testing.T) string {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	der, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)

	return string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: der}))
}

// The whole contract: a CA, a certificate from a CSR with require_cert, the
// device found by client ID, its certificates, a revoke and the CRL.
func TestCertificatesLifecycle(t *testing.T) {
	e := newEnv(t)

	tid := e.createTenant("aorg_1", nil)
	base := tenantPath(tid)
	d := e.provision(tid, "hub", map[string]any{"client_id": "cpdv_hub1"})

	expect(t, e.do(http.MethodGet, base+"/ca", nil), http.StatusNotFound)
	expect(t, e.do(http.MethodPost, base+"/devices/"+d.id+"/certificates", map[string]any{"csr_pem": newCSR(t)}),
		http.StatusConflict)

	ca := expect(t, e.do(http.MethodPost, base+"/ca", map[string]any{"common_name": "Acme hubs", "validity": "87600h"}),
		http.StatusCreated).json()
	assert.Equal(t, tid, ca["tenant_id"])
	assert.Contains(t, ca["certificate_pem"], "BEGIN CERTIFICATE")
	assert.Len(t, ca["fingerprint_sha256"], 64)

	for _, k := range []string{"not_before", "not_after"} {
		_, err := time.Parse(time.RFC3339, ca[k].(string))
		require.NoError(t, err, k)
	}

	expect(t, e.do(http.MethodPost, base+"/ca", nil), http.StatusConflict)
	assert.Equal(t, ca, expect(t, e.do(http.MethodGet, base+"/ca", nil), http.StatusOK).json())

	issued := expect(t, e.do(http.MethodPost, base+"/devices/"+d.id+"/certificates", map[string]any{
		"csr_pem": newCSR(t), "validity": "48h", "require_cert": true,
	}), http.StatusCreated).json()

	serial := issued["serial"].(string)
	assert.Len(t, serial, 32)
	assert.Equal(t, d.id, issued["device_id"])
	assert.Equal(t, "cpdv_hub1", issued["client_id"])
	assert.Equal(t, ca["certificate_pem"], issued["ca_pem"])
	assert.Equal(t, issued["certificate_pem"].(string)+issued["ca_pem"].(string), issued["chain_pem"])
	assert.Len(t, issued["fingerprint_sha256"], 64)

	notAfter, err := time.Parse(time.RFC3339, issued["not_after"].(string))
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(48*time.Hour), notAfter, time.Minute)

	found := expect(t, e.do(http.MethodGet, base+"/devices?client_id=cpdv_hub1", nil), http.StatusOK).json()["items"].([]any)
	require.Len(t, found, 1)
	assert.Equal(t, d.id, found[0].(map[string]any)["id"])
	assert.Equal(t, true, found[0].(map[string]any)["cert_required"], "require_cert set it")

	none := expect(t, e.do(http.MethodGet, base+"/devices?client_id=cpdv_other", nil), http.StatusOK).json()
	assert.Empty(t, none["items"])

	list := expect(t, e.do(http.MethodGet, base+"/devices/"+d.id+"/certificates", nil), http.StatusOK).json()["items"].([]any)
	require.Len(t, list, 1)

	rec := list[0].(map[string]any)
	assert.Equal(t, serial, rec["serial"])
	assert.Equal(t, d.id, rec["device_id"])
	assert.Equal(t, issued["fingerprint_sha256"], rec["fingerprint_sha256"])
	assert.NotContains(t, rec, "revoked_at")

	revoked := expect(t, e.do(http.MethodPost, base+"/certificates/"+strings.ToUpper(serial)+"/revoke",
		map[string]any{"reason": "hub replaced"}), http.StatusOK).json()
	assert.Equal(t, serial, revoked["serial"])
	assert.Equal(t, "hub replaced", revoked["revoked_reason"])
	assert.NotEmpty(t, revoked["revoked_at"])

	r := expect(t, e.do(http.MethodGet, base+"/ca/crl", nil), http.StatusOK)
	assert.Equal(t, "application/x-pem-file", r.Header.Get("Content-Type"))

	block, _ := pem.Decode(r.body)
	require.NotNil(t, block)
	assert.Equal(t, "X509 CRL", block.Type)

	crl, err := x509.ParseRevocationList(block.Bytes)
	require.NoError(t, err)
	require.Len(t, crl.RevokedCertificateEntries, 1)
	assert.Equal(t, serial, pki.SerialHex(crl.RevokedCertificateEntries[0].SerialNumber))

	list = expect(t, e.do(http.MethodGet, base+"/devices/"+d.id+"/certificates", nil), http.StatusOK).json()["items"].([]any)
	assert.Equal(t, "hub replaced", list[0].(map[string]any)["revoked_reason"])

	off := expect(t, e.do(http.MethodPut, base+"/devices/"+d.id+"/auth", map[string]any{"cert_required": false}),
		http.StatusOK).json()
	assert.Equal(t, false, off["cert_required"])
}

func TestCertificateRequestValidation(t *testing.T) {
	e := newEnv(t)

	tid := e.createTenant("aorg_1", nil)
	base := tenantPath(tid)
	d := e.provision(tid, "hub", nil)

	expect(t, e.do(http.MethodPost, base+"/ca", map[string]any{"validity": "1s"}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, base+"/ca", map[string]any{"validity": "soon"}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, base+"/ca", []byte("{")), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, tenantPath("ttnt_01h455vb4pex5vsknk084sn02q")+"/ca", nil), http.StatusNotFound)
	expect(t, e.do(http.MethodPost, "/tether/v1/tenants/nope/ca", nil), http.StatusBadRequest)

	// An empty body is fine: every field has a default.
	expect(t, e.do(http.MethodPost, base+"/ca", nil), http.StatusCreated)

	certs := base + "/devices/" + d.id + "/certificates"
	expect(t, e.do(http.MethodPost, certs, map[string]any{}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, certs, map[string]any{"csr_pem": "junk"}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, certs, map[string]any{"csr_pem": newCSR(t), "validity": "-1h"}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, base+"/devices/tdev_01h455vb4pex5vsknk084sn02q/certificates",
		map[string]any{"csr_pem": newCSR(t)}), http.StatusNotFound)
	expect(t, e.do(http.MethodGet, base+"/devices/tdev_01h455vb4pex5vsknk084sn02q/certificates", nil), http.StatusNotFound)

	expect(t, e.do(http.MethodPost, base+"/certificates/not-hex/revoke", nil), http.StatusBadRequest)
	expect(t, e.do(http.MethodPost, base+"/certificates/"+strings.Repeat("a", 32)+"/revoke", nil), http.StatusNotFound)

	expect(t, e.do(http.MethodPut, base+"/devices/"+d.id+"/auth", map[string]any{}), http.StatusBadRequest)
	expect(t, e.do(http.MethodPut, base+"/devices/tdev_01h455vb4pex5vsknk084sn02q/auth", map[string]any{"cert_required": true}),
		http.StatusNotFound)

	// Another tenant's device is not this tenant's.
	other := e.createTenant("aorg_2", nil)
	expect(t, e.do(http.MethodPost, tenantPath(other)+"/devices/"+d.id+"/certificates", map[string]any{"csr_pem": newCSR(t)}),
		http.StatusNotFound)
}

// Without Services.Certificates every certificate route answers 501.
func TestCertificateRoutesNeedTheService(t *testing.T) {
	e := newEnvWith(t, func(s *api.Services) { s.Certificates = nil })

	tid := e.createTenant("aorg_1", nil)
	base := tenantPath(tid)
	d := e.provision(tid, "hub", nil)

	for _, r := range []struct {
		method, path string
		body         any
	}{
		{http.MethodPost, base + "/ca", nil},
		{http.MethodGet, base + "/ca", nil},
		{http.MethodGet, base + "/ca/crl", nil},
		{http.MethodPost, base + "/devices/" + d.id + "/certificates", map[string]any{"csr_pem": newCSR(t)}},
		{http.MethodGet, base + "/devices/" + d.id + "/certificates", nil},
		{http.MethodPost, base + "/certificates/" + strings.Repeat("a", 32) + "/revoke", nil},
		{http.MethodPut, base + "/devices/" + d.id + "/auth", map[string]any{"cert_required": true}},
	} {
		expect(t, e.do(r.method, r.path, r.body), http.StatusNotImplemented)
	}
}

// cert_required true closes the device's key connections and refuses its
// key from then on; false lets it back in.
func TestDeviceAuthRefusesTheKey(t *testing.T) {
	e := newEnv(t)

	tid := e.createTenant("aorg_1", nil)
	base := tenantPath(tid)
	d := e.provision(tid, "hub", map[string]any{"client_id": "hub-1"})

	c := e.connect(d, "hub-1")

	r := expect(t, e.do(http.MethodPut, base+"/devices/"+d.id+"/auth", map[string]any{"cert_required": true}), http.StatusOK).json()
	assert.Equal(t, true, r["cert_required"])

	c.requireLost(t)

	_, err := e.tryConnect(d.username, d.password, "hub-1")
	require.Error(t, err, "the key is refused")

	pub := e.publish(d.username, d.password, map[string]any{"topic": "x", "payload": "aGk="})
	assert.Equal(t, http.StatusForbidden, pub.StatusCode, "on the HTTP publish endpoint too")

	expect(t, e.do(http.MethodPut, base+"/devices/"+d.id+"/auth", map[string]any{"cert_required": false}), http.StatusOK)

	e.connect(d, "hub-1")
}

func TestCertificateChangesAudited(t *testing.T) {
	spy := &auditSpy{}
	e := newEnvWith(t, func(s *api.Services) { s.Audit = spy })

	tid := e.createTenant("aorg_1", nil)
	base := tenantPath(tid)
	d := e.provision(tid, "hub", nil)

	expect(t, e.do(http.MethodPost, base+"/ca", nil), http.StatusCreated)

	issued := expect(t, e.do(http.MethodPost, base+"/devices/"+d.id+"/certificates",
		map[string]any{"csr_pem": newCSR(t), "require_cert": true}), http.StatusCreated).json()
	serial := issued["serial"].(string)

	expect(t, e.do(http.MethodPost, base+"/certificates/"+serial+"/revoke", nil), http.StatusOK)
	expect(t, e.do(http.MethodPut, base+"/devices/"+d.id+"/auth", map[string]any{"cert_required": false}), http.StatusOK)
	expect(t, e.do(http.MethodPost, base+"/devices/"+d.id+"/certificates", map[string]any{"csr_pem": "junk"}),
		http.StatusBadRequest)

	ca := spy.of(audit.ActionCACreate)
	require.Len(t, ca, 1)
	assert.Equal(t, tid, ca[0].TenantID)
	assert.Equal(t, audit.OutcomeSuccess, ca[0].Outcome)

	issue := spy.of(audit.ActionCertificateIssue)
	require.Len(t, issue, 2)
	assert.Equal(t, serial, issue[0].Meta[audit.MetaSerial])
	assert.Equal(t, true, issue[0].Meta[audit.MetaCertRequired])
	assert.Equal(t, d.id, issue[0].Subject)
	assert.Equal(t, audit.OutcomeFailure, issue[1].Outcome)
	assert.NotContains(t, issue[1].Meta, audit.MetaSerial)

	rev := spy.of(audit.ActionCertificateRevoke)
	require.Len(t, rev, 1)
	assert.Equal(t, serial, rev[0].Meta[audit.MetaSerial])

	auth := spy.of(audit.ActionDeviceAuth)
	require.Len(t, auth, 1)
	assert.Equal(t, false, auth[0].Meta[audit.MetaCertRequired])
	assert.Equal(t, d.id, auth[0].Subject)
}
