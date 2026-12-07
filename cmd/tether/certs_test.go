package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/broker"
)

func testCAKey(t *testing.T) string {
	t.Helper()

	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return base64.StdEncoding.EncodeToString(key)
}

// TETHER_CA_KEY wins over the file, and certs on without a key is refused
// before anything starts, naming the variable.
func TestCertsEnvWins(t *testing.T) {
	cfg := defaultConfig()
	cfg.Tether.Certs.Enabled = true
	cfg.Tether.Certs.EncryptionKey = "not a key"

	key := testCAKey(t)
	require.NoError(t, applyCerts(&cfg, key+"\n"))
	assert.Equal(t, key, cfg.Tether.Certs.EncryptionKey)

	require.NoError(t, applyCerts(&cfg, ""), "an empty variable leaves the file alone")
	assert.Equal(t, key, cfg.Tether.Certs.EncryptionKey)

	off := defaultConfig()
	require.NoError(t, applyCerts(&off, ""), "off needs no key")

	path := filepath.Join(t.TempDir(), "tether.yaml")
	yaml := "tether:\n  certs:\n    enabled: true\n  broker:\n    tls:\n      address: 127.0.0.1:0\n      cert_file: a\n      key_file: b\n      client_auth: request\n"
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))

	loaded, err := loadConfig(path, true)
	require.NoError(t, err)
	assert.True(t, loaded.Tether.Certs.Enabled)
	assert.Equal(t, broker.ClientAuthRequest, loaded.Tether.Broker.TLS.ClientAuth)
	assert.Equal(t, 720*time.Hour, loaded.Tether.Certs.DefaultValidity, "a key the file omits keeps its default")

	env := map[string]string{adminTokenEnv: testToken}
	err = run([]string{"--config", path}, func(k string) string { return env[k] }, io.Discard, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), caKeyEnv)
}

// serverCert writes a certificate for 127.0.0.1 into dir and returns its
// files and a pool trusting it.
func serverCert(t *testing.T, dir string) (certFile, keyFile string, pool *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tether-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	certFile, keyFile = filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool = x509.NewCertPool()
	pool.AddCert(cert)

	return certFile, keyFile, pool
}

// The binary's whole certificate path: a tenant CA and a device
// certificate from the admin API, a login with it on the TLS listener, the
// device's key refused once require_cert is set, and a revoke that closes
// the open connection and refuses the next one.
func TestBinaryClientCertificates(t *testing.T) {
	cfg := testConfig(t)
	certFile, keyFile, pool := serverCert(t, t.TempDir())
	cfg.Tether.Broker.TLS = &broker.TLSConfig{
		Address: "127.0.0.1:0", CertFile: certFile, KeyFile: keyFile, ClientAuth: broker.ClientAuthRequest,
	}
	cfg.Tether.Certs.Enabled = true
	require.NoError(t, applyCerts(&cfg, testCAKey(t)))

	s := start(t, cfg, testToken, false)

	tid := s.tenant(t)
	base := "/tether/v1/tenants/" + tid
	s.role(t, tid, "hub", []string{"hubs/%c/up"}, nil)

	dev := s.do(t, http.MethodPost, base+"/devices", testToken,
		map[string]any{"name": "hub", "client_id": "cpdv_hub1", "roles": []string{"hub"}}, http.StatusCreated)
	did := dev["device"].(map[string]any)["id"].(string)
	user, pass := dev["username"].(string), dev["password"].(string)

	// Before require_cert the key works.
	s.dial(t, s.ext.Broker().Addr().String(), "cpdv_hub1", user, pass)

	s.do(t, http.MethodPost, base+"/ca", testToken, nil, http.StatusCreated)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)

	issued := s.do(t, http.MethodPost, base+"/devices/"+did+"/certificates", testToken, map[string]any{
		"csr_pem":      string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr})),
		"require_cert": true,
	}, http.StatusCreated)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	pair, err := tls.X509KeyPair([]byte(issued["chain_pem"].(string)),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	require.NoError(t, err)

	tlsAddr := "ssl://" + s.ext.Broker().TLSAddr().String()
	tlsCfg := &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}

	lost := make(chan error, 1)
	c, err := dialTLS(t, tlsAddr, "cpdv_hub1", tlsCfg, lost)
	require.NoError(t, err)
	publish(t, c, "hubs/cpdv_hub1/up", "online")

	// The key is refused now, over plain TCP and over TLS without a
	// certificate.
	_, err = dialKey(t, "tcp://"+s.ext.Broker().Addr().String(), "cpdv_hub1", user, pass, nil)
	require.Error(t, err)

	_, err = dialKey(t, tlsAddr, "cpdv_hub1", user, pass, &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12})
	require.Error(t, err)

	s.do(t, http.MethodPost, base+"/certificates/"+issued["serial"].(string)+"/revoke", testToken,
		map[string]any{"reason": "test"}, http.StatusOK)

	select {
	case <-lost:
	case <-time.After(waitTimeout):
		require.FailNow(t, "the revoke did not close the connection")
	}

	_, err = dialTLS(t, tlsAddr, "cpdv_hub1", tlsCfg, nil)
	require.Error(t, err, "a revoked certificate is refused")
}

// dialTLS connects with a client certificate and no username or password.
func dialTLS(t *testing.T, addr, clientID string, tlsCfg *tls.Config, lost chan<- error) (pahov3.Client, error) {
	t.Helper()

	opts := pahov3.NewClientOptions().
		AddBroker(addr).
		SetClientID(clientID).
		SetTLSConfig(tlsCfg).
		SetProtocolVersion(4).
		SetCleanSession(true).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetConnectTimeout(waitTimeout)

	if lost != nil {
		opts.SetConnectionLostHandler(func(_ pahov3.Client, err error) { lost <- err })
	}

	return connectClient(t, opts)
}

// dialKey connects with a username and password, over TLS when tlsCfg is set.
func dialKey(t *testing.T, addr, clientID, user, pass string, tlsCfg *tls.Config) (pahov3.Client, error) {
	t.Helper()

	opts := pahov3.NewClientOptions().
		AddBroker(addr).
		SetClientID(clientID).
		SetUsername(user).
		SetPassword(pass).
		SetProtocolVersion(4).
		SetCleanSession(true).
		SetAutoReconnect(false).
		SetConnectRetry(false).
		SetConnectTimeout(waitTimeout)

	if tlsCfg != nil {
		opts.SetTLSConfig(tlsCfg)
	}

	return connectClient(t, opts)
}

func connectClient(t *testing.T, opts *pahov3.ClientOptions) (pahov3.Client, error) {
	t.Helper()

	c := pahov3.NewClient(opts)

	tok := c.Connect()
	if !tok.WaitTimeout(waitTimeout) {
		return nil, os.ErrDeadlineExceeded
	}

	if err := tok.Error(); err != nil {
		return nil, err
	}

	t.Cleanup(func() { c.Disconnect(0) })

	return c, nil
}
