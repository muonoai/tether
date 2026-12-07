package placement_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"testing"
	"time"

	pahov3 "github.com/eclipse/paho.mqtt.golang"
	pahov3packets "github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/store/memory"
	"github.com/muonoai/tether/tenant"
)

type allowAll struct{}

func (allowAll) Load(context.Context, *auth.Identity) (acl.Rules, []string, error) {
	return acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}, nil, nil
}

// startCell starts one broker of cell name with a TLS listener, sharing st's
// cells with the other.
func startCell(t *testing.T, name, certFile, keyFile string, st *memory.Store, ids map[string]*auth.Identity) *broker.Broker {
	t.Helper()

	cfg := broker.DefaultConfig()
	cfg.TCPAddress = ""
	cfg.TLS = &broker.TLSConfig{Address: "127.0.0.1:0", CertFile: certFile, KeyFile: keyFile}

	b, err := broker.New(cfg, broker.Deps{
		Auth: auth.NewStatic(ids), Perms: allowAll{},
		Placement: &broker.Placement{Cell: name, DefaultCell: "east", Cells: placement.NewDirectory(st)},
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_ = b.Stop(ctx)
	})

	return b
}

func connect311(t *testing.T, addr, serverName string, pool *x509.CertPool) error {
	t.Helper()

	opts := pahov3.NewClientOptions().AddBroker("ssl://" + addr).SetClientID("dev-1").
		SetUsername("dev").SetPassword("secret").SetProtocolVersion(4).
		SetAutoReconnect(false).SetConnectRetry(false).SetConnectTimeout(5 * time.Second).
		SetTLSConfig(&tls.Config{ServerName: serverName, RootCAs: pool, MinVersion: tls.VersionTLS12})

	c := pahov3.NewClient(opts)
	tok := c.Connect()
	require.True(t, tok.WaitTimeout(10*time.Second))

	if err := tok.Error(); err != nil {
		return err
	}

	c.Disconnect(0)

	return nil
}

// A 3.1.1 client has no redirect, so the SNI router is how it reaches its
// tenant's cell: through the router, by its tenant's hostname, it lands on
// west and gets in, while straight to east it is turned away.
func TestSNIRoutesAn311ClientToItsCell(t *testing.T) {
	certFile, keyFile, pool := certFiles(t, "acme.mqtt.example.com")
	st := memory.New()
	ctx := t.Context()

	tn := &tenant.Tenant{ID: id.NewTenantID(), AppID: "app", ExternalID: "acme", Enabled: true,
		Cell: "west", Hostname: "acme.mqtt.example.com"}
	require.NoError(t, st.CreateTenant(ctx, tn))

	ids := map[string]*auth.Identity{"dev": {Tenant: tn, PrincipalKind: auth.PrincipalKindAPIKey, PrincipalID: "akey_dev", Username: "dev"}}
	east := startCell(t, "east", certFile, keyFile, st, ids)
	west := startCell(t, "west", certFile, keyFile, st, ids)

	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "east", Address: east.TLSAddr().String()}))
	require.NoError(t, st.CreateCell(ctx, &cell.Cell{Name: "west", Address: west.TLSAddr().String()}))

	r := placement.NewRouter(placement.RouterConfig{Listen: "127.0.0.1:0", FallbackCell: "east"},
		placement.NewHosts(st, "east"), placement.NewDirectory(st), nil)

	addr, err := r.Listen(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = r.Close() })

	require.ErrorIs(t, connect311(t, east.TLSAddr().String(), "acme.mqtt.example.com", pool),
		pahov3packets.ErrorRefusedServerUnavailable, "east is the wrong cell")

	require.NoError(t, connect311(t, addr.String(), "acme.mqtt.example.com", pool),
		"the router sent it to west by its hostname")
}
