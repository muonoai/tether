package events_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/keysmith"
	kmemory "github.com/xraph/keysmith/store/memory"
	"github.com/xraph/warden"
	wmemory "github.com/xraph/warden/store/memory"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/events"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/perm"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/scope"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/store/memory"
)

// certEnv is env with a TLS listener that asks for client certificates,
// the certificate authenticator in front of keysmith, and the certificate
// service reporting to the same reactor as the keysmith plugin: the way the
// extension wires them with certs on.
type certEnv struct {
	*env
	st      *memory.Store
	tlsAddr string
	roots   *x509.CertPool
	certs   *service.Certificates
	ca      *pki.Authority
	cfg     pki.Config
}

func newCertEnv(t *testing.T) *certEnv {
	t.Helper()

	st := memory.New()
	t.Cleanup(func() { _ = st.Close() })

	tenants := service.NewTenants(st)

	tn, err := tenants.Create(t.Context(), service.CreateTenantInput{AppID: testApp, ExternalID: testOrg, Name: "Acme"})
	require.NoError(t, err)

	ks := events.NewKeysmithPlugin()

	km, err := keysmith.NewEngine(keysmith.WithStore(kmemory.New()), keysmith.WithExtension(ks))
	require.NoError(t, err)

	ks.MarkWired()

	wp := events.NewWardenPlugin(nil)

	wd, err := warden.NewEngine(warden.WithStore(wmemory.New()), warden.WithPlugin(wp))
	require.NoError(t, err)

	keys := auth.NewKeysmith(km, tenants, st)
	certAuth := auth.NewCertificates(st, st, tenants)

	certFile, keyFile, roots := serverCert(t)

	cfg := broker.DefaultConfig()
	cfg.TCPAddress = "127.0.0.1:0"
	cfg.TLS = &broker.TLSConfig{Address: "127.0.0.1:0", CertFile: certFile, KeyFile: keyFile, ClientAuth: broker.ClientAuthRequest}

	loader := perm.NewLoader(wd)

	b, err := broker.New(cfg, broker.Deps{Auth: auth.WithClientCertificates(certAuth, keys), Perms: loader})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()

		_ = b.Stop(ctx)
	})

	reactor := events.NewReactor(func(principal string) {
		keys.Evict(principal)
		certAuth.Evict(principal)
	}, b)
	ks.Bind(reactor)
	wp.Bind(reactor)

	pcfg := pki.Config{EncryptionKey: base64.StdEncoding.EncodeToString(randomBytes(t, pki.KeySize))}

	certs, err := service.NewCertificates(st, tenants, pcfg, service.WithInvalidator(reactor))
	require.NoError(t, err)

	bridge := service.NewWardenRoles(wd)

	e := &certEnv{
		env: &env{
			b: b, addr: b.Addr().String(), tenant: tn,
			devices: service.NewDevices(st, tenants, km, bridge, service.WithCertificates(certs)),
			roles:   perm.NewRoles(wd), bridge: bridge, wd: wd, loader: loader, ks: ks,
			wctx: scope.With(t.Context(), testApp, testOrg),
		},
		st: st, tlsAddr: b.TLSAddr().String(), roots: roots, certs: certs, cfg: pcfg,
	}

	// The CA is made here rather than through the service, so the tests can
	// sign certificates outside the service's profile with it. It is stored
	// sealed the same way, so the service issues from it too.
	e.ca = e.storeCA(t, tn.ID)

	return e
}

func randomBytes(t *testing.T, n int) []byte {
	t.Helper()

	b := make([]byte, n)
	_, err := rand.Read(b)
	require.NoError(t, err)

	return b
}

// storeCA makes a CA for the tenant and stores it sealed under the env's key.
func (e *certEnv) storeCA(t *testing.T, tid id.TenantID) *pki.Authority {
	t.Helper()

	a, certPEM, keyDER, err := pki.GenerateCA(tid, "", time.Hour, time.Now())
	require.NoError(t, err)

	key, err := e.cfg.Key()
	require.NoError(t, err)

	sealer, err := pki.NewSealer(key)
	require.NoError(t, err)

	sealed, err := sealer.Seal(tid, keyDER)
	require.NoError(t, err)
	require.NoError(t, e.st.CreateCA(t.Context(), &pki.CA{TenantID: tid, CertificatePEM: certPEM, EncryptedKey: sealed}))

	return a
}

// issue asks the service for a certificate for the device and returns the
// TLS certificate to present.
func (e *certEnv) issue(t *testing.T, deviceID id.DeviceID, requireCert bool) (tls.Certificate, *service.IssuedCertificate) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	require.NoError(t, err)

	got, err := e.certs.Issue(t.Context(), e.tenant.ID, deviceID, service.IssueInput{
		CSRPEM:      string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csr})),
		RequireCert: requireCert,
	})
	require.NoError(t, err)

	return pair(t, []byte(got.ChainPEM), key), got
}

// signed is a leaf for the device signed by a outside the service: not
// recorded unless record is set, valid for validity.
func (e *certEnv) signed(t *testing.T, a *pki.Authority, deviceID id.DeviceID, validity time.Duration, record bool) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	got, err := a.Issue(pki.Leaf{
		TenantID: e.tenant.ID, DeviceID: deviceID, CommonName: "hub-1", PublicKey: key.Public(),
		NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(validity),
	})
	require.NoError(t, err)

	if record {
		require.NoError(t, e.st.CreateCertificate(t.Context(), &pki.Certificate{
			Serial: got.Serial, TenantID: e.tenant.ID, DeviceID: deviceID, FingerprintSHA256: pki.Fingerprint(got.DER),
			NotBefore: got.Cert.NotBefore, NotAfter: got.Cert.NotAfter,
		}))
	}

	return pair(t, append([]byte(pki.EncodeCertificate(got.DER)), pki.EncodeCertificate(a.Cert.Raw)...), key)
}

func pair(t *testing.T, chainPEM []byte, key *ecdsa.PrivateKey) tls.Certificate {
	t.Helper()

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	p, err := tls.X509KeyPair(chainPEM, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	require.NoError(t, err)

	return p
}

// connectTLS connects a 5.0 client over TLS, presenting cert when it has
// one, with username and password only when they are set.
func connectTLS(t *testing.T, addr string, roots *x509.CertPool, cert *tls.Certificate, clientID, username, password string) (*client, *paho.Connack, error) {
	t.Helper()

	cfg := &tls.Config{RootCAs: roots, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}
	if cert != nil {
		cfg.Certificates = []tls.Certificate{*cert}
	}

	d := &tls.Dialer{NetDialer: &net.Dialer{Timeout: waitTimeout}, Config: cfg}

	tc, err := d.DialContext(t.Context(), "tcp", addr)
	require.NoError(t, err)

	// paho writes a packet's header and body separately, and its pinger
	// sends a PINGREQ from a goroutine of its own right after the CONNACK.
	// A TCP connection takes a packet in one writev, but a tls.Conn takes
	// each piece alone, so without the lock the PINGREQ can land inside
	// another packet, and the broker closes the connection as malformed.
	conn := packets.NewThreadSafeConn(tc)

	msgs := make(chan message, 1024)
	discs := make(chan *paho.Disconnect, 1)
	c := paho.NewClient(paho.ClientConfig{
		Conn: conn,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){
			func(pr paho.PublishReceived) (bool, error) {
				msgs <- message{Topic: pr.Packet.Topic, Payload: string(pr.Packet.Payload)}

				return true, nil
			},
		},
		OnServerDisconnect: func(d *paho.Disconnect) {
			select {
			case discs <- d:
			default:
			}
		},
	})

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	cp := &paho.Connect{ClientID: clientID, CleanStart: true, KeepAlive: 30}
	if username != "" {
		cp.Username, cp.UsernameFlag = username, true
		cp.Password, cp.PasswordFlag = []byte(password), true
	}

	ca, err := c.Connect(ctx, cp)
	if err != nil {
		_ = conn.Close()

		return nil, ca, err
	}

	t.Cleanup(func() { _ = c.Disconnect(&paho.Disconnect{ReasonCode: 0}) })

	return &client{Client: c, conn: conn, msgs: msgs, disconnects: discs}, ca, nil
}

// refusedWith asserts a connect failed with a CONNACK carrying code.
func refusedWith(t *testing.T, code byte, ca *paho.Connack, err error) {
	t.Helper()

	require.Error(t, err)
	require.NotNil(t, ca, "refused with a CONNACK")
	assert.Equal(t, code, ca.ReasonCode)
}

// serverCert writes a self-signed certificate for 127.0.0.1 and returns its
// files and a pool trusting it.
func serverCert(t *testing.T) (certFile, keyFile string, pool *x509.CertPool) {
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

	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "server.crt"), filepath.Join(dir, "server.key")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool = x509.NewCertPool()
	pool.AddCert(cert)

	return certFile, keyFile, pool
}

// A device logs in with its certificate and no password, holds its key's
// grants, and is disconnected the moment the certificate is revoked; the
// certificate is refused after that.
func TestCertificateLoginAndRevoke(t *testing.T) {
	e := newCertEnv(t)
	e.role(t, "hub", acl.Rules{Publish: []string{"hubs/%c/up"}, Subscribe: []string{"hubs/%c/cmd"}})
	creds := e.provision(t, service.ProvisionInput{ClientID: "hub-1", Roles: []string{"hub"}})

	cert, issued := e.issue(t, creds.Device.ID, false)

	c, ca, err := connectTLS(t, e.tlsAddr, e.roots, &cert, "hub-1", "", "")
	require.NoError(t, err)
	assert.Equal(t, byte(0), ca.ReasonCode)

	// The grants are the device key's roles, %c included.
	assert.Equal(t, []byte{1, 0x87}, subscribe(t, c, "hubs/hub-1/cmd", "hubs/hub-2/cmd"))

	// A role change on the key reaches the certificate's connection.
	require.NoError(t, e.devices.SetRoles(t.Context(), e.tenant.ID, creds.Device.ID, []string{}))
	assert.Eventually(t, func() bool {
		return publish(t, c, "hubs/hub-1/up", "x") == 0x87
	}, waitTimeout, 20*time.Millisecond, "the dropped role's grant is gone")

	_, err = e.certs.Revoke(t.Context(), e.tenant.ID, issued.Serial, "stolen")
	require.NoError(t, err)

	assert.Equal(t, byte(0x98), disconnectedWithin(t, c, time.Second), "administrative action")

	_, ca, err = connectTLS(t, e.tlsAddr, e.roots, &cert, "hub-1", "", "")
	refusedWith(t, 0x86, ca, err)
}

// Setting cert_required closes the device's key connections and refuses its
// key, and leaves its certificate connection alone.
func TestCertRequiredRefusesTheKey(t *testing.T) {
	e := newCertEnv(t)
	e.role(t, "hub", acl.Rules{Subscribe: []string{"hubs/%c/cmd"}})
	creds := e.provision(t, service.ProvisionInput{ClientID: "hub-1", Roles: []string{"hub"}})

	keyConn := mustConnect(t, e.addr, "hub-1", creds)

	cert, _ := e.issue(t, creds.Device.ID, true)

	assert.Equal(t, byte(0x98), disconnectedWithin(t, keyConn, time.Second), "require_cert closes the key's connection")

	_, ca, err := connect(t, e.addr, "hub-1", creds.Username, creds.Password)
	refusedWith(t, 0x87, ca, err)

	// Over TLS without a certificate, the key is refused the same way.
	_, ca, err = connectTLS(t, e.tlsAddr, e.roots, nil, "hub-1", creds.Username, creds.Password)
	refusedWith(t, 0x87, ca, err)

	c, _, err := connectTLS(t, e.tlsAddr, e.roots, &cert, "hub-1", "", "")
	require.NoError(t, err)

	_, err = e.certs.SetCertRequired(t.Context(), e.tenant.ID, creds.Device.ID, true)
	require.NoError(t, err)

	assert.Equal(t, []byte{1}, subscribe(t, c, "hubs/hub-1/cmd"))
	assertConnected(t, c)

	// A certificate that is presented is all that counts: with a key in the
	// password too, it is still the certificate that logs in.
	_, _, err = connectTLS(t, e.tlsAddr, e.roots, &cert, "hub-1", creds.Username, "wrong password")
	require.NoError(t, err)
}

// connectTLS's client writes whole packets however many goroutines write at
// once. paho's own pinger is one of them: its PINGREQ, sent as soon as the
// client is connected, used to land inside the first SUBSCRIBE now and then,
// and the broker closed the connection over the malformed packet.
func TestTLSClientWritesWholePackets(t *testing.T) {
	e := newCertEnv(t)
	e.role(t, "hub", acl.Rules{Subscribe: []string{"hubs/%c/cmd"}})
	creds := e.provision(t, service.ProvisionInput{ClientID: "hub-1", Roles: []string{"hub"}})

	c, _, err := connectTLS(t, e.tlsAddr, e.roots, nil, "hub-1", creds.Username, creds.Password)
	require.NoError(t, err)

	// A bounded burst of PINGREQs beside each SUBSCRIBE: more than the broker
	// reads at once would only queue the SUBACK behind them.
	for range 600 {
		var pings sync.WaitGroup

		for range 4 {
			pings.Go(func() {
				for range 10 {
					if _, err := packets.NewControlPacket(packets.PINGREQ).WriteTo(c.conn); err != nil {
						return
					}
				}
			})
		}

		codes := subscribe(t, c, "hubs/hub-1/cmd")

		pings.Wait()
		require.Equal(t, []byte{1}, codes)
	}

	assertConnected(t, c)
}

func TestCertificateRefusals(t *testing.T) {
	e := newCertEnv(t)
	e.role(t, "hub", acl.Rules{Subscribe: []string{"hubs/%c/cmd"}})
	creds := e.provision(t, service.ProvisionInput{ClientID: "hub-1", Roles: []string{"hub"}})
	did := creds.Device.ID

	// Another tenant's CA: a certificate that names this tenant's device
	// but was signed by a CA this tenant does not have.
	other, _, _, err := pki.GenerateCA(id.NewTenantID(), "rogue", time.Hour, time.Now())
	require.NoError(t, err)

	rogue := e.signed(t, other, did, time.Hour, false)
	_, ca, err := connectTLS(t, e.tlsAddr, e.roots, &rogue, "hub-1", "", "")
	refusedWith(t, 0x86, ca, err)

	// Signed by the right CA, but its serial was never issued.
	unknown := e.signed(t, e.ca, did, time.Hour, false)
	_, ca, err = connectTLS(t, e.tlsAddr, e.roots, &unknown, "hub-1", "", "")
	refusedWith(t, 0x86, ca, err)

	// A good certificate with another client ID than the device's pin.
	good, _ := e.issue(t, did, false)
	_, ca, err = connectTLS(t, e.tlsAddr, e.roots, &good, "hub-2", "", "")
	refusedWith(t, 0x87, ca, err)

	// Revoking the device revokes its certificates.
	require.NoError(t, e.devices.Revoke(t.Context(), e.tenant.ID, did, "gone"))
	_, ca, err = connectTLS(t, e.tlsAddr, e.roots, &good, "hub-1", "", "")
	refusedWith(t, 0x86, ca, err)
}

// The session of a certificate ends at its NotAfter.
func TestCertificateSessionEndsAtNotAfter(t *testing.T) {
	e := newCertEnv(t)
	creds := e.provision(t, service.ProvisionInput{ClientID: "hub-1"})

	// NotAfter is a whole second, so this certificate ends 2 to 3 s from
	// now.
	short := e.signed(t, e.ca, creds.Device.ID, 3*time.Second, true)

	c, _, err := connectTLS(t, e.tlsAddr, e.roots, &short, "hub-1", "", "")
	require.NoError(t, err)

	assert.Equal(t, byte(0xA0), disconnectedWithin(t, c, waitTimeout), "maximum connect time")
}
