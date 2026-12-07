package placement_test

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
)

// certFiles writes a self-signed certificate for every name in names (and
// 127.0.0.1) to dir and returns its files and a pool that trusts it.
func certFiles(t *testing.T, names ...string) (certFile, keyFile string, pool *x509.CertPool) {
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
		DNSNames:              names,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	keyDER, err := x509.MarshalECPrivateKey(key)
	require.NoError(t, err)

	dir := t.TempDir()
	certFile = filepath.Join(dir, "cert.pem")
	keyFile = filepath.Join(dir, "key.pem")
	require.NoError(t, os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600))
	require.NoError(t, os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600))

	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)

	pool = x509.NewCertPool()
	pool.AddCert(cert)

	return certFile, keyFile, pool
}

// echoCell is a TLS server that answers each line with "<name>:<line>".
func echoCell(t *testing.T, name, certFile, keyFile string) string {
	t.Helper()

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	require.NoError(t, err)

	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}

			go func() {
				defer c.Close()

				r := bufio.NewReader(c)
				for {
					line, err := r.ReadString('\n')
					if err != nil {
						return
					}

					if _, err := io.WriteString(c, name+":"+line); err != nil {
						return
					}
				}
			}()
		}
	}()

	return ln.Addr().String()
}

// routed is a deployment of two echo cells behind a router.
type routed struct {
	router string
	pool   *x509.CertPool
	st     *memory.Store
}

func startRouted(t *testing.T, fallback string) *routed {
	t.Helper()

	certFile, keyFile, pool := certFiles(t, "acme.example.com", "globex.example.com", "nobody.example.com", "lost.example.com")
	st := memory.New()
	ctx := t.Context()

	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "east", Address: echoCell(t, "east", certFile, keyFile)}))
	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "west", Address: echoCell(t, "west", certFile, keyFile)}))
	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "dark"}))

	for host, c := range map[string]string{"acme.example.com": "west", "globex.example.com": "", "lost.example.com": "dark"} {
		require.NoError(t, st.CreateTenant(ctx, &tenant.Tenant{
			ID: id.NewTenantID(), AppID: "app", ExternalID: host, Enabled: true, Cell: c, Hostname: host,
		}))
	}

	r := placement.NewRouter(placement.RouterConfig{Listen: "127.0.0.1:0", FallbackCell: fallback},
		placement.NewHosts(st, "east"), placement.NewDirectory(st), nil)

	addr, err := r.Listen(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	return &routed{router: addr.String(), pool: pool, st: st}
}

// ask dials the router with serverName and returns the reply to one line, or
// the error.
func (r *routed) ask(t *testing.T, serverName string) (string, error) {
	t.Helper()

	d := &tls.Dialer{Config: &tls.Config{ServerName: serverName, RootCAs: r.pool, MinVersion: tls.VersionTLS12}}
	if serverName == "" {
		d.Config.InsecureSkipVerify = true
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	c, err := d.DialContext(ctx, "tcp", r.router)
	if err != nil {
		return "", err
	}
	defer c.Close()

	_ = c.SetDeadline(time.Now().Add(5 * time.Second))

	if _, werr := io.WriteString(c, "hi\n"); werr != nil {
		return "", werr
	}

	line, err := bufio.NewReader(c).ReadString('\n')

	return strings.TrimSpace(line), err
}

func TestRouterRoutesByServerName(t *testing.T) {
	r := startRouted(t, "east")

	got, err := r.ask(t, "acme.example.com")
	require.NoError(t, err)
	assert.Equal(t, "west:hi", got, "acme lives in west")

	got, err = r.ask(t, "ACME.example.com")
	require.NoError(t, err)
	assert.Equal(t, "west:hi", got, "server names match without case")

	got, err = r.ask(t, "globex.example.com")
	require.NoError(t, err)
	assert.Equal(t, "east:hi", got, "a tenant with no cell lives in the default cell")

	got, err = r.ask(t, "nobody.example.com")
	require.NoError(t, err)
	assert.Equal(t, "east:hi", got, "a name of no tenant goes to the fallback cell")

	got, err = r.ask(t, "")
	require.NoError(t, err)
	assert.Equal(t, "east:hi", got, "no server name goes to the fallback cell")

	_, err = r.ask(t, "lost.example.com")
	require.Error(t, err, "a cell with no address closes the connection")
}

func TestRouterWithoutFallbackClosesUnknownNames(t *testing.T) {
	r := startRouted(t, "")

	got, err := r.ask(t, "acme.example.com")
	require.NoError(t, err)
	assert.Equal(t, "west:hi", got)

	_, err = r.ask(t, "nobody.example.com")
	require.Error(t, err)
}

// Bytes that are not a ClientHello get nothing back and a closed connection.
func TestRouterClosesNonTLS(t *testing.T) {
	r := startRouted(t, "east")

	c, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", r.router)
	require.NoError(t, err)
	defer c.Close()

	_, err = io.WriteString(c, "\x10\x0c\x00\x04MQTT\x04\x02\x00\x3c\x00\x00")
	require.NoError(t, err)

	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))

	n, err := c.Read(make([]byte, 16))
	assert.Zero(t, n)
	require.Error(t, err)

	var ne net.Error
	assert.False(t, errors.As(err, &ne) && ne.Timeout(), "closed at once, not left hanging: %v", err)
}

// A moved hostname keeps its cached cell until Evict.
func TestHostsCacheAndEvict(t *testing.T) {
	st := memory.New()
	ctx := t.Context()
	tn := &tenant.Tenant{ID: id.NewTenantID(), AppID: "app", ExternalID: "o", Cell: "west", Hostname: "acme.example.com"}
	require.NoError(t, st.CreateTenant(ctx, tn))

	h := placement.NewHosts(st, "east")

	got, ok, err := h.CellOf(ctx, "acme.example.com.")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, "west", got, "a trailing dot is ignored")

	tn.Cell = "north"
	require.NoError(t, st.UpdateTenant(ctx, tn))

	got, _, err = h.CellOf(ctx, "acme.example.com")
	require.NoError(t, err)
	assert.Equal(t, "west", got, "cached")

	h.Evict("ACME.example.com")

	got, _, err = h.CellOf(ctx, "acme.example.com")
	require.NoError(t, err)
	assert.Equal(t, "north", got)

	_, ok, err = h.CellOf(ctx, "")
	require.NoError(t, err)
	assert.False(t, ok)

	_, ok, err = h.CellOf(ctx, "other.example.com")
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestRouterConfigValidate(t *testing.T) {
	assert.NoError(t, placement.RouterConfig{}.Validate(), "no listener runs nothing")
	assert.NoError(t, placement.RouterConfig{Listen: ":8883", FallbackCell: "east"}.Validate())
	assert.Error(t, placement.RouterConfig{Listen: ":8883", FallbackCell: "East"}.Validate())
	assert.Error(t, placement.RouterConfig{Listen: ":8883", DialTimeout: -time.Second}.Validate())
}

// Close ends routed connections and Serve.
func TestRouterClose(t *testing.T) {
	certFile, keyFile, pool := certFiles(t, "acme.example.com")
	st := memory.New()
	ctx := t.Context()

	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "east", Address: echoCell(t, "east", certFile, keyFile)}))

	r := placement.NewRouter(placement.RouterConfig{FallbackCell: "east"}, placement.NewHosts(st, "east"), placement.NewDirectory(st), nil)

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	served := make(chan error, 1)

	go func() { served <- r.Serve(ln) }()

	td := &tls.Dialer{Config: &tls.Config{ServerName: "acme.example.com", RootCAs: pool, MinVersion: tls.VersionTLS12}}

	c, err := td.DialContext(t.Context(), "tcp", ln.Addr().String())
	require.NoError(t, err)
	defer c.Close()

	require.NoError(t, r.Close())
	require.ErrorIs(t, <-served, placement.ErrRouterClosed)

	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	_, err = c.Read(make([]byte, 1))
	require.Error(t, err, "the routed connection was closed")

	require.ErrorIs(t, r.Serve(ln), placement.ErrRouterClosed)
}
