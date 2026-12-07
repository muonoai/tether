package broker

import (
	"io"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// The wire tests check acks byte for byte, on a single node and
// in a one-node cell, since the Paho interop suite found the two disagreeing
// (interop/RESULTS.md).

// wireModes runs fn against a single node and a one-node cell, each with u1
// in one tenant under rules and spy as its audit sink.
func wireModes(t *testing.T, rules acl.Rules, fn func(t *testing.T, addr string, spy *auditSpy)) {
	t.Helper()

	t.Run("single node", func(t *testing.T) {
		tn := newTenant(tenant.Limits{})
		spy := &auditSpy{}
		b := startBrokerWith(t, testConfig(), map[string]*auth.Identity{"u1": ident(tn, "u1")},
			map[string]acl.Rules{"u1": rules}, withAudit(spy))

		fn(t, b.Addr().String(), spy)
	})

	t.Run("cell", func(t *testing.T) {
		tn := newTenant(tenant.Limits{})
		spy := &auditSpy{}
		c := startClusterWith(t, 1, testConfig(), map[string]*auth.Identity{"u1": ident(tn, "u1")},
			fakePerms{rules: map[string]acl.Rules{"u1": rules}}, withAudit(spy))

		fn(t, c.addr(0), spy)
	})
}

// readFrame reads one whole MQTT packet from conn as it came off the wire.
func readFrame(t *testing.T, conn net.Conn) []byte {
	t.Helper()

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(logWait)))

	head := make([]byte, 1, 5)
	_, err := io.ReadFull(conn, head)
	require.NoError(t, err)

	length, shift := 0, 0

	for {
		var b [1]byte

		_, err = io.ReadFull(conn, b[:])
		require.NoError(t, err)

		head = append(head, b[0])
		length |= int(b[0]&0x7f) << shift
		shift += 7

		if b[0] < 0x80 {
			break
		}
	}

	body := make([]byte, length)
	_, err = io.ReadFull(conn, body)
	require.NoError(t, err)

	return append(head, body...)
}

// A 5.0 ack carries none of the properties of the packet it answers, and a
// success carries no reason code either: PUBACK and PUBREC answer a publish
// with user properties in four bytes, as does the PUBCOMP to a PUBREL with
// them. Mochi copied them all onto the ack, and gave a QoS 1 PUBACK reason
// 0x01, which the Paho suite's client refuses.
func TestAckCarriesNoPublishProperties(t *testing.T) {
	wireModes(t, acl.Rules{Publish: []string{"#"}}, func(t *testing.T, addr string, _ *auditSpy) {
		conn := rawConnect5(t, addr, "acks", "u1")
		user := []packets.User{{Key: "a", Value: "1"}, {Key: "c", Value: "1"}}

		writePacket(t, conn, &packets.Publish{
			Topic: "t/1", QoS: 1, PacketID: 1, Payload: []byte("one"),
			Properties: &packets.Properties{User: user},
		})
		assert.Equal(t, []byte{0x40, 0x02, 0x00, 0x01}, readFrame(t, conn), "PUBACK")

		writePacket(t, conn, &packets.Publish{
			Topic: "t/2", QoS: 2, PacketID: 2, Payload: []byte("two"),
			Properties: &packets.Properties{User: user},
		})
		assert.Equal(t, []byte{0x50, 0x02, 0x00, 0x02}, readFrame(t, conn), "PUBREC")

		writePacket(t, conn, &packets.Pubrel{PacketID: 2, Properties: &packets.Properties{User: user}})
		assert.Equal(t, []byte{0x70, 0x02, 0x00, 0x02}, readFrame(t, conn), "PUBCOMP")
	})
}
