package cluster_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"

	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/cluster/clustertest"
)

// localhostCert is a self-signed certificate for the name localhost and no IP
// address. The test process trusts it from the first call on, in place of the
// system's roots: Config has no CA setting, and x509 takes fallback roots once
// per process.
var localhostCert = sync.OnceValues(func() (tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, err
	}

	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "tether test nats"},
		DNSNames:              []string{"localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return tls.Certificate{}, err
	}

	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, err
	}

	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	x509.SetFallbackRoots(pool)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, nil
})

// localhostURL is the server's client URL by name, with the given scheme.
func localhostURL(t *testing.T, scheme string, s *server.Server) string {
	t.Helper()

	addr, ok := s.Addr().(*net.TCPAddr)
	if !ok {
		t.Fatalf("server address %v is not TCP", s.Addr())
	}

	return fmt.Sprintf("%s://localhost:%d", scheme, addr.Port)
}

// A node given one URL of a cluster that requires TLS learns the other
// servers inside TLS before Connect returns. nats.go ignores the list in the
// INFO it reads before the handshake, so without the second one the automatic
// replica count of a fresh cell would be 1 and the node could not fail over.
// The servers advertise 127.0.0.1, which the certificate does not hold: the
// name of the first server has to carry over to them.
func TestConnectTLSOneURL(t *testing.T) {
	t.Setenv("GODEBUG", "x509usefallbackroots=1")

	cert, err := localhostCert()
	if err != nil {
		t.Fatal(err)
	}

	for _, scheme := range []string{"tls", "nats"} {
		t.Run(scheme, func(t *testing.T) {
			nc := clustertest.StartClusterWith(t, 3, func(o *server.Options) {
				o.TLSConfig = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
				o.TLSTimeout = 5
			})

			c, err := cluster.Connect(ctxT(t, 20*time.Second), externalConfig([]string{localhostURL(t, scheme, nc.Servers[0])}), nil)
			if err != nil {
				t.Fatal(err)
			}

			t.Cleanup(c.Close)

			if _, err := c.NC().TLSConnectionState(); err != nil {
				t.Fatalf("the connection is not TLS: %v", err)
			}

			if got := c.Replicas(); got != 3 {
				t.Fatalf("Replicas = %d (discovered %v), want 3", got, c.NC().DiscoveredServers())
			}

			first := c.NC().ConnectedServerName()

			nc.Stop(0)

			deadline := time.Now().Add(15 * time.Second)
			for !c.NC().IsConnected() || c.NC().ConnectedServerName() == first {
				if time.Now().After(deadline) {
					t.Fatalf("no fail-over from %s: %v", first, c.NC().LastError())
				}

				time.Sleep(20 * time.Millisecond)
			}

			if _, err := c.NC().TLSConnectionState(); err != nil {
				t.Fatalf("the connection after the fail-over is not TLS: %v", err)
			}
		})
	}
}

// A tls:// URL never falls back to plain text, and one is enough to ask for
// TLS from every server listed.
func TestConnectTLSWantedNotOffered(t *testing.T) {
	plain := clustertest.Start(t, 1)[0]
	secure := "tls://" + strings.TrimPrefix(plain, "nats://")

	for name, urls := range map[string][]string{
		"one url": {secure},
		"mixed":   {plain, secure},
	} {
		t.Run(name, func(t *testing.T) {
			c, err := cluster.Connect(ctxT(t, 10*time.Second), externalConfig(urls), nil)
			if err == nil {
				c.Close()
				t.Fatal("Connect with a tls:// URL took a server without TLS")
			}

			if !errors.Is(err, cluster.ErrUnavailable) || !errors.Is(err, nats.ErrSecureConnWanted) {
				t.Fatalf("Connect = %v, want ErrUnavailable and ErrSecureConnWanted", err)
			}
		})
	}
}

// A node that knows one server of a cluster says so at start, unless it was
// told to stay there. A cluster that advertises nothing looks to the client
// like one older than nats-server 2.12 does over TLS.
func TestConnectWarnsOneServer(t *testing.T) {
	urls := clustertest.StartClusterWith(t, 3, func(o *server.Options) { o.Cluster.NoAdvertise = true }).URLs()

	for name, tc := range map[string]struct {
		urls        []string
		noDiscovery bool
		want        bool
	}{
		"one url":               {urls: urls[:1], want: true},
		"every url":             {urls: urls},
		"one url, no discovery": {urls: urls[:1], noDiscovery: true},
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer

			cfg := externalConfig(tc.urls)
			cfg.NoDiscovery = tc.noDiscovery
			cfg.Replicas = 3

			c, err := cluster.Connect(ctxT(t, 20*time.Second), cfg, slog.New(slog.NewTextHandler(&logs, nil)))
			if err != nil {
				t.Fatal(err)
			}

			c.Close()

			if got := strings.Contains(logs.String(), "none to fail over to"); got != tc.want {
				t.Fatalf("warned = %v, want %v; log:\n%s", got, tc.want, logs.String())
			}
		})
	}
}
