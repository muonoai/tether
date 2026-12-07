package broker

import (
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// A connection the broker closes keeps reading for a short while, so that
// what it wrote last reaches the client. Closing a TCP socket outright makes
// the kernel answer the client's next segment with a reset, and a reset
// throws away whatever the client hasn't read yet. A client still writing
// when the broker gives up on it (a publish over the receive maximum, a
// takeover, a kick, a refused CONNECT with a packet pipelined behind it) then
// gets ECONNRESET or a broken pipe instead of the DISCONNECT or CONNACK that
// says why. The Paho suite's test_flow_control2 is exactly that: it answers
// each of 1024 PUBRECs with a PUBREL before it reaches the DISCONNECT 0x93
// behind them (interop/RESULTS.md).
//
// So a close sends FIN (CloseWrite) and leaves the socket open behind it,
// discarding what the client sends until it closes its end, lingerTimeout
// passes or lingerLimit bytes have come in. HTTP servers have done the same
// for decades. For mochi the connection is closed at once: every Read,
// Write and deadline after Close fails with net.ErrClosed, and a Read that
// was blocked returns.
const (
	lingerTimeout = 2 * time.Second
	lingerLimit   = 1 << 20
)

// lingerListener accepts connections that close as lingerConn does. Anything
// but a *net.TCPConn passes through untouched.
type lingerListener struct {
	net.Listener
}

// Accept implements net.Listener.
func (l lingerListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}

	tc, ok := c.(*net.TCPConn)
	if !ok {
		return c, nil
	}

	return &lingerConn{Conn: tc, tcp: tc}, nil
}

// lingerConn is a TCP connection whose Close half-closes it and drains it in
// the background.
type lingerConn struct {
	net.Conn

	tcp *net.TCPConn

	// rmu is held for as long as a Read runs, so the drain starts only
	// once the Read that Close woke has returned and nothing else reads.
	rmu sync.Mutex

	// dmu orders deadline changes against Close: once Close has woken a
	// blocked Read with a past deadline, nobody may set a later one before
	// that Read has returned.
	dmu sync.Mutex

	closed atomic.Bool
}

// longAgo is a read deadline that has passed, to wake a blocked Read.
var longAgo = time.Unix(1, 0)

// Read implements net.Conn. After Close it returns net.ErrClosed, even for
// bytes the socket had already read.
func (c *lingerConn) Read(p []byte) (int, error) {
	c.rmu.Lock()
	defer c.rmu.Unlock()

	if c.closed.Load() {
		return 0, net.ErrClosed
	}

	n, err := c.tcp.Read(p)
	if c.closed.Load() {
		return 0, net.ErrClosed
	}

	return n, err
}

// Write implements net.Conn.
func (c *lingerConn) Write(p []byte) (int, error) {
	if c.closed.Load() {
		return 0, net.ErrClosed
	}

	return c.tcp.Write(p)
}

// SetDeadline implements net.Conn.
func (c *lingerConn) SetDeadline(t time.Time) error {
	c.dmu.Lock()
	defer c.dmu.Unlock()

	if c.closed.Load() {
		return net.ErrClosed
	}

	return c.tcp.SetDeadline(t)
}

// SetReadDeadline implements net.Conn.
func (c *lingerConn) SetReadDeadline(t time.Time) error {
	c.dmu.Lock()
	defer c.dmu.Unlock()

	if c.closed.Load() {
		return net.ErrClosed
	}

	return c.tcp.SetReadDeadline(t)
}

// CloseWrite shuts the writing side down, as (*net.TCPConn).CloseWrite does.
func (c *lingerConn) CloseWrite() error {
	return c.tcp.CloseWrite()
}

// Close implements net.Conn. It sends FIN after everything already written
// and leaves the drain to close the socket. If the socket can't be
// half-closed (the client already reset it), it closes it outright.
func (c *lingerConn) Close() error {
	c.dmu.Lock()

	if c.closed.Swap(true) {
		c.dmu.Unlock()

		return net.ErrClosed
	}

	err := c.tcp.SetReadDeadline(longAgo)
	c.dmu.Unlock()

	if err != nil {
		return c.tcp.Close()
	}

	if err := c.tcp.CloseWrite(); err != nil {
		return c.tcp.Close()
	}

	go c.drain()

	return nil
}

// drain discards what the client still sends, then closes the socket.
func (c *lingerConn) drain() {
	c.rmu.Lock()
	defer c.rmu.Unlock()

	if c.tcp.SetReadDeadline(time.Now().Add(lingerTimeout)) == nil {
		// Any error ends it: the client's EOF, a reset or the deadline.
		buf := make([]byte, 4096)

		for total := 0; total < lingerLimit; {
			n, err := c.tcp.Read(buf)
			if err != nil {
				break
			}

			total += n
		}
	}

	_ = c.tcp.Close()
}
