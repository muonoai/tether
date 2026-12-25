package broker

import (
	"fmt"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// A subscriber with a small Receive Maximum that falls behind and then
// acknowledges everything gets everything, once and in order, with never more
// unacknowledged than it asked for, on one node and in a cell. mochi sent
// what had waited for room out of order, and forgot it as it did: its PUBACK
// made no room for the next, and after a few windows nothing more came.
func TestReceiveMaximumLive(t *testing.T) {
	const (
		total   = 60
		recvMax = 5
	)

	run := func(t *testing.T, addr string) {
		t.Helper()

		m, _ := rawPersist(t, addr, "slow", recvMax)
		rawSubscribe(t, m, 1, "w/#")

		pub, _, err := connect5(t, addr, "pub", "u1", true)
		require.NoError(t, err)

		for i := range total {
			require.Equal(t, byte(0), publishQ(t, pub, "w/x", fmt.Sprintf("m%d", i), 1))
		}

		var unacked []uint16

		for i := range total {
			cp := readFor(t, m, 10*time.Second)
			require.NotNil(t, cp, "nothing more after %d of %d messages", i, total)
			require.Equal(t, packets.PUBLISH, cp.Type)

			p, ok := cp.Content.(*packets.Publish)
			require.True(t, ok)
			require.Equal(t, fmt.Sprintf("m%d", i), string(p.Payload))

			unacked = append(unacked, p.PacketID)
			if len(unacked) < recvMax {
				continue
			}

			if i < 2*recvMax {
				require.Nil(t, readFor(t, m, 200*time.Millisecond), "more than the Receive Maximum unacknowledged")
			}

			writePacket(t, m, &packets.Puback{PacketID: unacked[0], Properties: &packets.Properties{}})
			unacked = unacked[1:]
		}
	}

	t.Run("cell", func(t *testing.T) { run(t, startCluster(t, 1).addr(0)) })
	t.Run("node", func(t *testing.T) {
		tn := newTenant(tenant.Limits{})
		all := acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}
		run(t, startBroker(t, map[string]*auth.Identity{"u1": ident(tn, "u1")}, map[string]acl.Rules{"u1": all}).Addr().String())
	})
}
