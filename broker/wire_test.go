package broker

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// The wire tests check acks and refusals byte for byte, on a single node and
// in a one-node cell, since the Paho interop suite found the two disagreeing
// (interop/RESULTS.md).

// wireModes runs fn against a single node and a one-node cell, each with u1
// in one tenant under rules and spy as its audit sink.
func wireModes(t *testing.T, rules acl.Rules, fn func(t *testing.T, addr string, spy *auditSpy)) {
	t.Helper()

	wireModesWith(t, testConfig(), rules, nil, fn)
}

// wireModesWith is wireModes with cfg, and before (when not nil) run on each
// broker before it starts.
func wireModesWith(t *testing.T, cfg Config, rules acl.Rules, before func(*Broker),
	fn func(t *testing.T, addr string, spy *auditSpy),
) {
	t.Helper()

	setup := func(spy *auditSpy) func(*Broker) {
		return func(b *Broker) {
			withAudit(spy)(b)

			if before != nil {
				before(b)
			}
		}
	}

	t.Run("single node", func(t *testing.T) {
		tn := newTenant(tenant.Limits{})
		spy := &auditSpy{}
		b := startBrokerWith(t, cfg, map[string]*auth.Identity{"u1": ident(tn, "u1")},
			map[string]acl.Rules{"u1": rules}, setup(spy))

		fn(t, b.Addr().String(), spy)
	})

	t.Run("cell", func(t *testing.T) {
		tn := newTenant(tenant.Limits{})
		spy := &auditSpy{}
		c := startClusterWith(t, 1, cfg, map[string]*auth.Identity{"u1": ident(tn, "u1")},
			fakePerms{rules: map[string]acl.Rules{"u1": rules}}, setup(spy))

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

// requireClosedSilently fails unless the server closes conn without sending
// another byte.
func requireClosedSilently(t *testing.T, conn net.Conn) {
	t.Helper()

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(logWait)))

	buf := make([]byte, 64)
	n, err := conn.Read(buf)

	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		t.Fatal("connection still open")
	}

	require.Error(t, err)
	assert.Zero(t, n, "the server wrote % x before closing", buf[:n])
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

// A refused 5.0 publish gets PUBACK or PUBREC 0x87 with nothing else on it,
// the same five bytes on a single node as in a cell, is audited, and leaves
// the connection open.
func TestRefusedPublishAck5(t *testing.T) {
	wireModes(t, acl.Rules{Publish: []string{"ok/#"}}, func(t *testing.T, addr string, spy *auditSpy) {
		conn := rawConnect5(t, addr, "refused5", "u1")

		writePacket(t, conn, &packets.Publish{Topic: "no/1", QoS: 1, PacketID: 1, Payload: []byte("x"), Properties: &packets.Properties{}})
		assert.Equal(t, []byte{0x40, 0x03, 0x00, 0x01, 0x87}, readFrame(t, conn), "PUBACK 0x87")

		writePacket(t, conn, &packets.Publish{Topic: "no/2", QoS: 2, PacketID: 2, Payload: []byte("x"), Properties: &packets.Properties{}})
		assert.Equal(t, []byte{0x50, 0x03, 0x00, 0x02, 0x87}, readFrame(t, conn), "PUBREC 0x87")

		writePacket(t, conn, &packets.Publish{Topic: "ok/3", QoS: 1, PacketID: 3, Payload: []byte("x"), Properties: &packets.Properties{}})
		assert.Equal(t, []byte{0x40, 0x02, 0x00, 0x03}, readFrame(t, conn), "the connection lives on")

		evs := spy.await(t, audit.ActionACLDenied, 2)
		assert.Equal(t, "no/1", evs[0].Meta[audit.MetaTopic])
		assert.Equal(t, "no/2", evs[1].Meta[audit.MetaTopic])
	})
}

// rawPublish311 encodes a 3.1.1 PUBLISH. A QoS 0 one has no packet ID.
func rawPublish311(name string, qos byte, id uint16, payload string) []byte {
	var body bytes.Buffer

	_ = binary.Write(&body, binary.BigEndian, uint16(len(name)))
	body.WriteString(name)

	if qos > 0 {
		_ = binary.Write(&body, binary.BigEndian, id)
	}

	body.WriteString(payload)

	return append([]byte{0x30 | qos<<1, byte(body.Len())}, body.Bytes()...)
}

// MQTT 3.1.1 has no failure ack and no server DISCONNECT. A refused QoS 0
// publish is dropped, and a refused QoS 1 one closes the connection without
// a byte: a PUBACK would say the message was kept, and the DISCONNECT Tether
// used to send is a protocol error to a strict client. Both are audited.
func TestRefusedPublish311ClosesSilently(t *testing.T) {
	wireModes(t, acl.Rules{Publish: []string{"ok/#"}}, func(t *testing.T, addr string, spy *auditSpy) {
		conn, code := rawConnect311(t, addr, "refused311")
		require.Equal(t, byte(0), code)

		_, err := conn.Write(rawPublish311("no/0", 0, 0, "x"))
		require.NoError(t, err)

		_, err = conn.Write([]byte{0xc0, 0x00}) // PINGREQ
		require.NoError(t, err)
		assert.Equal(t, []byte{0xd0, 0x00}, readFrame(t, conn), "PINGRESP: a refused QoS 0 publish keeps the connection")

		_, err = conn.Write(rawPublish311("ok/1", 1, 1, "x"))
		require.NoError(t, err)
		assert.Equal(t, []byte{0x40, 0x02, 0x00, 0x01}, readFrame(t, conn), "PUBACK")

		_, err = conn.Write(rawPublish311("no/2", 1, 2, "x"))
		require.NoError(t, err)
		requireClosedSilently(t, conn)

		evs := spy.await(t, audit.ActionACLDenied, 2)
		assert.Equal(t, "no/0", evs[0].Meta[audit.MetaTopic])
		assert.Equal(t, "no/2", evs[1].Meta[audit.MetaTopic])
	})
}

// A session takeover closes the old 3.1.1 connection without a byte, since
// 3.1.1 has no server DISCONNECT, where a 5.0 one still gets DISCONNECT 0x8E.
// Either way the takeover and the old connection's end, with reason 0x8E,
// are audited, and the new connection carries on.
func TestTakeoverDisconnect(t *testing.T) {
	wireModes(t, acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}, func(t *testing.T, addr string, spy *auditSpy) {
		old, code := rawConnect311(t, addr, "same311")
		require.Equal(t, byte(0), code)

		cur, code := rawConnect311(t, addr, "same311")
		require.Equal(t, byte(0), code)

		requireClosedSilently(t, old)

		_, err := cur.Write([]byte{0xc0, 0x00}) // PINGREQ
		require.NoError(t, err)
		assert.Equal(t, []byte{0xd0, 0x00}, readFrame(t, cur), "PINGRESP on the new connection")

		old5 := rawConnect5(t, addr, "same5", "u1")
		rawConnect5(t, addr, "same5", "u1")

		frame := readFrame(t, old5)
		require.GreaterOrEqual(t, len(frame), 3)
		assert.Equal(t, byte(0xe0), frame[0], "DISCONNECT")
		assert.Equal(t, byte(packets.DisconnectSessionTakenOver), frame[2], "reason 0x8E")

		spy.await(t, audit.ActionTakeover, 2)

		for _, ev := range spy.await(t, audit.ActionDisconnect, 2) {
			assert.Equal(t, 0x8e, ev.Meta["reason_code"], ev.ClientID)
		}
	})
}

// A client still writing when the broker disconnects it reads the
// DISCONNECT anyway. Over the receive maximum the broker sends DISCONNECT
// 0x93 behind the PUBRECs it already owed, and the client answers each
// PUBREC with a PUBREL before it gets there, the way the Paho suite's
// test_flow_control2 does. A socket closed outright answered the first
// PUBREL with a reset, and the client got a broken pipe or ECONNRESET in
// place of the DISCONNECT.
func TestDisconnectReachesWritingClient(t *testing.T) {
	const limit = 256

	wireModesWith(t, testConfig(), acl.Rules{Publish: []string{"#"}}, func(b *Broker) { b.receiveMaximum = limit },
		func(t *testing.T, addr string, _ *auditSpy) {
			conn := rawConnect5(t, addr, "flow", "u1")

			for id := uint16(1); id <= limit+1; id++ {
				writePacket(t, conn, &packets.Publish{
					Topic: "flow/x", QoS: 2, PacketID: id, Payload: []byte("x"), Properties: &packets.Properties{},
				})
			}

			// Let the broker close its end before the first PUBREL goes out.
			time.Sleep(200 * time.Millisecond)

			for {
				frame := readFrame(t, conn)
				if frame[0] == 0x50 {
					writePacket(t, conn, &packets.Pubrel{PacketID: binary.BigEndian.Uint16(frame[2:4])})

					continue
				}

				require.Equal(t, byte(0xe0), frame[0], "want DISCONNECT, got % x", frame)
				require.GreaterOrEqual(t, len(frame), 3)
				assert.Equal(t, byte(0x93), frame[2], "reason code")

				break
			}

			requireClosedSilently(t, conn)
		})
}

// A 5.0 client asking for a keep alive above MaxKeepAlive, or for none, gets
// MaxKeepAlive as Server Keep Alive, and the broker holds it to it. One
// asking for less keeps its own and hears nothing, and so does a 3.1.1
// client, which has no way to be told.
func TestServerKeepAlive(t *testing.T) {
	cfg := testConfig()
	cfg.MaxKeepAlive = time.Second

	connect := func(t *testing.T, addr string, version byte, keepAlive uint16) (net.Conn, []byte) {
		t.Helper()

		conn, err := dial(t, addr)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.Close() })

		if version == 5 {
			_, err = (&packets.Connect{
				ProtocolName: "MQTT", ProtocolVersion: 5, ClientID: "ka", CleanStart: true, KeepAlive: keepAlive,
				Username: "u1", UsernameFlag: true, Password: []byte("s"), PasswordFlag: true,
				Properties: &packets.Properties{},
			}).WriteTo(conn)
		} else {
			// paho.golang writes only 5.0 packets.
			_, err = conn.Write(rawConnect311Packet("ka", keepAlive))
		}

		require.NoError(t, err)

		return conn, readFrame(t, conn)
	}

	connack5 := func(t *testing.T, addr string, keepAlive uint16) (net.Conn, *packets.Connack) {
		t.Helper()

		conn, frame := connect(t, addr, 5, keepAlive)
		cp, err := packets.ReadPacket(bytes.NewReader(frame))
		require.NoError(t, err)
		require.Equal(t, packets.CONNACK, cp.Type)

		ack := cp.Content.(*packets.Connack)
		require.Equal(t, byte(0), ack.ReasonCode)

		return conn, ack
	}

	wireModesWith(t, cfg, acl.Rules{Publish: []string{"#"}}, nil, func(t *testing.T, addr string, _ *auditSpy) {
		for _, ka := range []uint16{0, 120} {
			conn, ack := connack5(t, addr, ka)
			require.NotNil(t, ack.Properties.ServerKeepAlive, "keep alive %d", ka)
			assert.Equal(t, uint16(1), *ack.Properties.ServerKeepAlive, "keep alive %d", ka)

			// Silent past one and a half times the server's keep alive,
			// the client is gone, whatever it asked for.
			start := time.Now()
			requireClosedSilently(t, conn)
			assert.Less(t, time.Since(start), 10*time.Second, "keep alive %d", ka)
		}

		_, ack := connack5(t, addr, 1)
		assert.Nil(t, ack.Properties.ServerKeepAlive, "a keep alive under the cap")

		conn, frame := connect(t, addr, 4, 120)
		assert.Equal(t, []byte{0x20, 0x02, 0x00, 0x00}, frame, "3.1.1 CONNACK")

		// The 3.1.1 client keeps its 120 seconds: still open after the
		// 5.0 one would have gone.
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))

		_, err := conn.Read(make([]byte, 1))

		var ne net.Error
		require.ErrorAs(t, err, &ne)
		assert.True(t, ne.Timeout(), "3.1.1 connection closed: %v", err)
	})
}

// rawConnect311Packet is a clean 3.1.1 CONNECT of u1 with the given keep
// alive.
func rawConnect311Packet(clientID string, keepAlive uint16) []byte {
	var body bytes.Buffer

	str := func(s string) {
		_ = binary.Write(&body, binary.BigEndian, uint16(len(s)))
		body.WriteString(s)
	}

	str("MQTT")
	body.Write([]byte{4, 0xC2})
	_ = binary.Write(&body, binary.BigEndian, keepAlive)
	str(clientID)
	str("u1")
	str("s")

	return append([]byte{0x10, byte(body.Len())}, body.Bytes()...)
}
