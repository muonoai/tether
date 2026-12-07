package broker

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// peerSpy is an Authenticator that records the client certificates each
// CONNECT carried and lets everyone in as one identity.
type peerSpy struct {
	ident *auth.Identity

	mu   sync.Mutex
	seen map[string][]*x509.Certificate
}

func (p *peerSpy) Authenticate(_ context.Context, c auth.Credentials) (*auth.Identity, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.seen[c.ClientID] = c.PeerCertificates

	return p.ident, nil
}

func (p *peerSpy) certs(clientID string) []*x509.Certificate {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.seen[clientID]
}

// clientCert is a throwaway self-signed client certificate; nothing in the
// broker verifies it.
func clientCert(t *testing.T) tls.Certificate {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject:      pkix.Name{CommonName: "device"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)

	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

func TestTLSClientAuth_config(t *testing.T) {
	for _, v := range []string{"", ClientAuthOff, ClientAuthRequest} {
		cfg := testConfig()
		cfg.TLS = &TLSConfig{Address: "127.0.0.1:0", CertFile: "c", KeyFile: "k", ClientAuth: v}

		_, err := cfg.withDefaults()
		require.NoError(t, err, v)
	}

	cfg := testConfig()
	cfg.TLS = &TLSConfig{Address: "127.0.0.1:0", CertFile: "c", KeyFile: "k", ClientAuth: "require"}

	_, err := cfg.withDefaults()
	require.ErrorIs(t, err, tether.ErrInvalidInput)

	var none *TLSConfig
	assert.False(t, none.ClientAuthRequested())
}

// With client_auth: request the certificate a client presents reaches the
// authenticator, a client without one still connects, and the plain
// listener never carries one. With it off the listener never asks.
func TestTLSClientAuth_reachesAuthenticator(t *testing.T) {
	for _, mode := range []string{ClientAuthRequest, ClientAuthOff} {
		t.Run(mode, func(t *testing.T) {
			ta := newTenant(tenant.Limits{})
			certFile, keyFile, pool := selfSigned(t, t.TempDir())

			cfg := testConfig()
			cfg.TLS = &TLSConfig{Address: "127.0.0.1:0", CertFile: certFile, KeyFile: keyFile, ClientAuth: mode}

			spy := &peerSpy{ident: ident(ta, "a"), seen: map[string][]*x509.Certificate{}}

			b, err := New(cfg, Deps{Auth: spy, Perms: fakePerms{rules: map[string]acl.Rules{}}, Logger: testLogger()})
			require.NoError(t, err)
			require.NoError(t, b.Start(t.Context()))
			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
				defer cancel()

				_ = b.Stop(ctx)
			})

			cert := clientCert(t)
			base := &tls.Config{RootCAs: pool, ServerName: "127.0.0.1", MinVersion: tls.VersionTLS12}

			withCert := base.Clone()
			withCert.Certificates = []tls.Certificate{cert}

			_, err = connect311TLS(t, "ssl://"+b.tlsAddr.String(), "with-cert", "a", nil, withCert)
			require.NoError(t, err)

			_, err = connect311TLS(t, "ssl://"+b.tlsAddr.String(), "no-cert", "a", nil, base)
			require.NoError(t, err)

			_, err = connect311(t, b.Addr().String(), "plain", "a", nil)
			require.NoError(t, err)

			if mode == ClientAuthRequest {
				got := spy.certs("with-cert")
				require.Len(t, got, 1)
				assert.Equal(t, cert.Certificate[0], got[0].Raw)
			} else {
				assert.Empty(t, spy.certs("with-cert"), "a listener that does not ask gets nothing")
			}

			assert.Empty(t, spy.certs("no-cert"))
			assert.Empty(t, spy.certs("plain"))
		})
	}
}
