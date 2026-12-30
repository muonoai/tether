package mqtt

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"
)

// Tests of what this copy changes in mochi's send window (README.md).

// windowClient is a client with a receive maximum of n on a server, with its write loop
// running. sent has the packet ids of the publishes it is sent, in order.
func windowClient(t *testing.T, n int32) (s *Server, cl *Client, sent chan packets.Packet) {
	t.Helper()

	s = newServer()
	conn, w := net.Pipe()
	cl = s.NewClient(w, "t1", "window", false)
	cl.Properties.ProtocolVersion = 5
	cl.State.Inflight.ResetSendQuota(n)
	s.Clients.Add(cl)

	go cl.WriteLoop()

	sent = make(chan packets.Packet, 1024)
	peer := newClient(conn, cl.ops)
	peer.Properties.ProtocolVersion = 5

	go func() {
		for {
			fh := new(packets.FixedHeader)
			if err := peer.ReadFixedHeader(fh); err != nil {
				return
			}
			pk, err := peer.ReadPacket(fh)
			if err != nil {
				return
			}
			sent <- pk
		}
	}()

	t.Cleanup(func() {
		cl.Stop(nil)
		_ = conn.Close()
	})

	return s, cl, sent
}

func deliver(t *testing.T, s *Server, cl *Client, qos byte, payload byte) {
	t.Helper()

	_, err := s.publishToClient(cl, packets.Subscription{Filter: "a", Qos: 2}, packets.Packet{
		FixedHeader: packets.FixedHeader{Type: packets.Publish, Qos: qos}, TopicName: "a", Payload: []byte{payload}, Created: time.Now().Unix(),
	})
	require.NoError(t, err)
}

func next(t *testing.T, sent chan packets.Packet) packets.Packet {
	t.Helper()

	select {
	case pk := <-sent:
		return pk
	case <-time.After(5 * time.Second):
		require.FailNow(t, "nothing sent in 5s")
		return packets.Packet{}
	}
}

func nothing(t *testing.T, sent chan packets.Packet) {
	t.Helper()

	select {
	case pk := <-sent:
		require.FailNow(t, "sent over the receive maximum", "%v", pk)
	case <-time.After(30 * time.Millisecond):
	}
}

func ackOf(pk packets.Packet) packets.Packet {
	return packets.Packet{FixedHeader: packets.FixedHeader{Type: packets.Puback}, PacketID: pk.PacketID}
}

// A client that acknowledges everything gets everything, in order, never over its
// receive maximum. mochi forgot a queued packet when it sent it, so its PUBACK did not
// return the quota, and the client got nothing more after its second window.
func TestWindowRefills(t *testing.T) {
	const window, total = 5, 40

	s, cl, sent := windowClient(t, window)
	for i := range total {
		deliver(t, s, cl, 1, byte(i))
	}

	var unacked []packets.Packet
	for i := range total {
		pk := next(t, sent)
		require.Equal(t, []byte{byte(i)}, pk.Payload)

		unacked = append(unacked, pk)
		if len(unacked) == window {
			nothing(t, sent)
			require.NoError(t, s.processPacket(cl, ackOf(unacked[0])))
			unacked = unacked[1:]
		}
	}

	for _, pk := range unacked {
		require.NoError(t, s.processPacket(cl, ackOf(pk)))
	}

	require.Zero(t, cl.State.Inflight.Len())
	require.Zero(t, atomic.LoadInt64(&s.Info.Inflight))
	require.Equal(t, int32(window), atomic.LoadInt32(&cl.State.Inflight.sendQuota))
}

// A PUBREC that refuses a QoS 2 delivery ends it, and returns its quota.
func TestWindowRefillsAfterRefusedPubrec(t *testing.T) {
	s, cl, sent := windowClient(t, 1)
	for i := range 3 {
		deliver(t, s, cl, 2, byte(i))
	}

	for i := range 3 {
		pk := next(t, sent)
		require.Equal(t, []byte{byte(i)}, pk.Payload)
		require.NoError(t, s.processPacket(cl, packets.Packet{
			FixedHeader: packets.FixedHeader{Type: packets.Pubrec}, PacketID: pk.PacketID, ReasonCode: packets.ErrUnspecifiedError.Code,
		}))
	}
}

// A delivery that expires unacknowledged returns its quota.
func TestWindowRefillsAfterExpiry(t *testing.T) {
	s, cl, sent := windowClient(t, 1)
	deliver(t, s, cl, 1, 0)
	deliver(t, s, cl, 1, 1)
	first := next(t, sent)

	held, ok := cl.State.Inflight.Get(first.PacketID)
	require.True(t, ok)
	held.Created -= 100
	cl.State.Inflight.Set(held)

	require.Equal(t, []uint16{first.PacketID}, cl.ClearExpiredInflights(time.Now().Unix(), 50))
	require.Equal(t, []byte{1}, next(t, sent).Payload)
}

// Dropping a queued packet returns no quota: it holds none.
func TestDropQueued(t *testing.T) {
	s, cl, sent := windowClient(t, 1)
	for i := range 3 {
		deliver(t, s, cl, 1, byte(i))
	}
	first := next(t, sent)

	q, ok := cl.State.Inflight.NextImmediate()
	require.True(t, ok)
	require.True(t, cl.State.Inflight.Drop(q.PacketID))
	require.Zero(t, atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	nothing(t, sent)

	require.NoError(t, s.processPacket(cl, ackOf(first)))
	require.Equal(t, []byte{2}, next(t, sent).Payload)
}

// A resumed session sends again what the client had not acknowledged, within the new
// connection's receive maximum, and then the rest, once each and in order.
func TestWindowOnResume(t *testing.T) {
	const total = 10

	for _, window := range []int32{0, 2, 5} {
		s, old, sent := windowClient(t, 4)
		for i := range total {
			deliver(t, s, old, 1, byte(i))
		}
		for range 4 {
			next(t, sent)
		}

		s, cl, sent := windowClient(t, 0)
		cl.State.Inflight = old.State.Inflight.Clone()
		cl.State.Inflight.ResetSendQuota(window)

		cl.wakeQueue()
		nothing(t, sent) // not before the resend

		require.NoError(t, cl.ResendInflightMessages(true))

		for i := range total {
			pk := next(t, sent)
			require.Equal(t, []byte{byte(i)}, pk.Payload, "window %d", window)
			require.Equal(t, i < 4, pk.FixedHeader.Dup, "window %d, packet %d", window, i)
			require.NoError(t, s.processPacket(cl, ackOf(pk)))
		}

		nothing(t, sent)
		require.Zero(t, cl.State.Inflight.Len())
		require.Equal(t, window, atomic.LoadInt32(&cl.State.Inflight.sendQuota))
	}
}

// NextImmediate took the read lock twice, which deadlocks with a writer between.
func TestNextImmediateWithWriters(t *testing.T) {
	i := NewInflights()
	for id := range uint16(50) {
		i.Set(packets.Packet{PacketID: id + 1, Expiry: -1})
	}

	var wg sync.WaitGroup
	for g := range uint16(8) {
		wg.Go(func() {
			for n := range 20000 {
				if g%2 == 0 {
					i.NextImmediate()
				} else {
					i.Set(packets.Packet{PacketID: 100 + g, Expiry: int64(n % 2)})
				}
			}
		})
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "deadlocked")
	}
}
