package placement

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/tenant"
)

// Defaults for RouterConfig.
const (
	// DefaultHelloTimeout bounds how long the router waits for a client's
	// TLS ClientHello.
	DefaultHelloTimeout = 5 * time.Second

	// DefaultDialTimeout bounds the router's dial to a cell.
	DefaultDialTimeout = 5 * time.Second

	// DefaultMissTTL is how long Hosts remembers that a hostname names no
	// tenant, so a client hammering an unknown name does not hammer the
	// store.
	DefaultMissTTL = 5 * time.Second

	// maxHello caps the bytes the router reads looking for a ClientHello.
	// A ClientHello fits in one TLS record, at most 16 KiB plus its header.
	maxHello = 16*1024 + 5
)

// RouterConfig configures an SNI router.
type RouterConfig struct {
	// Listen is the address the router accepts TLS connections on, such as
	// ":8883". Empty runs no router.
	Listen string `yaml:"listen" json:"listen"`

	// FallbackCell is where a connection goes when its server name is
	// missing or names no tenant with a hostname: usually the default cell,
	// whose nodes redirect an MQTT 5 client of another cell's tenant once it
	// has authenticated. Empty closes such a connection.
	FallbackCell string `yaml:"fallback_cell" json:"fallback_cell"`

	// HelloTimeout bounds the wait for the ClientHello. Default 5 s.
	HelloTimeout time.Duration `yaml:"hello_timeout" json:"hello_timeout"`

	// DialTimeout bounds the dial to the cell's address. Default 5 s.
	DialTimeout time.Duration `yaml:"dial_timeout" json:"dial_timeout"`
}

// Validate reports whether the config can run. An empty Listen is valid and
// runs nothing.
func (c RouterConfig) Validate() error {
	if c.Listen == "" {
		return nil
	}

	if c.FallbackCell != "" {
		if err := cell.CheckName(c.FallbackCell); err != nil {
			return fmt.Errorf("placement: router.fallback_cell: %w", err)
		}
	}

	if c.HelloTimeout < 0 || c.DialTimeout < 0 {
		return errors.New("placement: router timeouts must not be negative")
	}

	return nil
}

// HostnameLookup finds the tenant a hostname names. store.Store is one.
type HostnameLookup interface {
	GetTenantByHostname(ctx context.Context, hostname string) (*tenant.Tenant, error)
}

// Hosts maps a TLS server name to the cell its tenant lives in, from memory
// for DefaultCacheTTL, and remembers a name that names no tenant for
// DefaultMissTTL. A tenant with no cell lives in defaultCell.
type Hosts struct {
	get         HostnameLookup
	defaultCell string
	ttl, miss   time.Duration
	now         func() time.Time

	mu      sync.Mutex
	entries map[string]hostEntry
}

type hostEntry struct {
	cell    string // "" for a name that names no tenant
	expires time.Time
}

// NewHosts returns a Hosts over get, with defaultCell the home of a tenant
// that has no cell.
func NewHosts(get HostnameLookup, defaultCell string) *Hosts {
	return &Hosts{
		get: get, defaultCell: defaultCell, ttl: DefaultCacheTTL, miss: DefaultMissTTL, now: time.Now,
		entries: make(map[string]hostEntry),
	}
}

// CellOf returns the cell of the tenant whose hostname is serverName, and
// false when no tenant has it. serverName is matched without case and
// without a trailing dot. An error reading the store is returned and not
// remembered.
func (h *Hosts) CellOf(ctx context.Context, serverName string) (cellName string, found bool, err error) {
	name := strings.TrimSuffix(strings.ToLower(serverName), ".")
	if name == "" {
		return "", false, nil
	}

	now := h.now()

	h.mu.Lock()

	if e, ok := h.entries[name]; ok && now.Before(e.expires) {
		h.mu.Unlock()

		return e.cell, e.cell != "", nil
	}

	h.mu.Unlock()

	t, err := h.get.GetTenantByHostname(ctx, name)

	switch {
	case errors.Is(err, tether.ErrNotFound):
		h.remember(name, "", now.Add(h.miss))

		return "", false, nil
	case err != nil:
		return "", false, err
	}

	home := t.Cell
	if home == "" {
		home = h.defaultCell
	}

	h.remember(name, home, now.Add(h.ttl))

	return home, home != "", nil
}

// Evict forgets serverName, so a hostname that moved is looked up again.
func (h *Hosts) Evict(serverName string) {
	h.mu.Lock()
	defer h.mu.Unlock()

	delete(h.entries, strings.TrimSuffix(strings.ToLower(serverName), "."))
}

func (h *Hosts) remember(name, home string, expires time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.entries[name] = hostEntry{cell: home, expires: expires}
}

// CellResolver maps a server name to its tenant's cell. *Hosts is one.
type CellResolver interface {
	CellOf(ctx context.Context, serverName string) (cellName string, found bool, err error)
}

// CellLookup finds a registered cell. *Directory is one.
type CellLookup interface {
	Cell(ctx context.Context, name string) (*cell.Cell, error)
}

// Router is an SNI router: the load balancer half of placement. It accepts
// TLS connections without terminating them, reads the server name from the
// ClientHello, and forwards the connection, ClientHello included, to the
// Address of the cell whose tenant has that hostname. TLS is end to end
// between the client and the cell, and the router never sees a credential.
//
// A connection whose server name is missing or names no tenant goes to
// FallbackCell, or is closed without one. One whose cell is not registered
// or has no Address, or whose cell does not answer, is closed. MQTT over
// TLS is the use: any TLS protocol routes the same way.
type Router struct {
	cfg   RouterConfig
	hosts CellResolver
	cells CellLookup
	log   *slog.Logger
	dial  func(ctx context.Context, network, addr string) (net.Conn, error)

	mu     sync.Mutex
	ln     net.Listener
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

// NewRouter returns a router with cfg over hosts and cells. A nil log
// discards.
func NewRouter(cfg RouterConfig, hosts CellResolver, cells CellLookup, log *slog.Logger) *Router {
	if cfg.HelloTimeout <= 0 {
		cfg.HelloTimeout = DefaultHelloTimeout
	}

	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = DefaultDialTimeout
	}

	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}

	d := &net.Dialer{Timeout: cfg.DialTimeout}

	return &Router{cfg: cfg, hosts: hosts, cells: cells, log: log, dial: d.DialContext, conns: make(map[net.Conn]struct{})}
}

// ErrRouterClosed is what Serve returns once Close has run.
var ErrRouterClosed = errors.New("placement: router closed")

// Listen opens cfg.Listen and serves it in the background until Close. It
// returns the listener's address.
func (r *Router) Listen(ctx context.Context) (net.Addr, error) {
	lc := &net.ListenConfig{}

	ln, err := lc.Listen(ctx, "tcp", r.cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("placement: router listen: %w", err)
	}

	go func() {
		if err := r.Serve(ln); err != nil && !errors.Is(err, ErrRouterClosed) {
			r.log.Warn("tether: sni router stopped", slog.Any("error", err))
		}
	}()

	return ln.Addr(), nil
}

// Serve accepts connections on ln and routes each one, until Close or a
// listener error. It closes ln when it returns.
func (r *Router) Serve(ln net.Listener) error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		_ = ln.Close()

		return ErrRouterClosed
	}

	r.ln = ln
	r.mu.Unlock()

	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			r.mu.Lock()
			closed := r.closed
			r.mu.Unlock()

			if closed {
				return ErrRouterClosed
			}

			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue
			}

			return fmt.Errorf("placement: router accept: %w", err)
		}

		if !r.track(conn) {
			_ = conn.Close()

			return ErrRouterClosed
		}

		r.wg.Go(func() {
			defer r.untrack(conn)

			r.route(conn)
		})
	}
}

// Close stops accepting, closes every routed connection and waits for their
// goroutines.
func (r *Router) Close() error {
	r.mu.Lock()
	r.closed = true
	ln := r.ln

	conns := make([]net.Conn, 0, len(r.conns))
	for c := range r.conns {
		conns = append(conns, c)
	}
	r.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}

	for _, c := range conns {
		_ = c.Close()
	}

	r.wg.Wait()

	return nil
}

func (r *Router) track(c net.Conn) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.closed {
		return false
	}

	r.conns[c] = struct{}{}

	return true
}

func (r *Router) untrack(c net.Conn) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.conns, c)
}

// route reads the ClientHello, picks the cell and splices the connection to
// it. It always closes client.
func (r *Router) route(client net.Conn) {
	defer client.Close()

	if err := client.SetReadDeadline(time.Now().Add(r.cfg.HelloTimeout)); err != nil {
		return
	}

	serverName, hello, err := readServerName(client)
	if err != nil {
		r.log.Debug("tether: sni router: no ClientHello", slog.String("remote", client.RemoteAddr().String()), slog.Any("error", err))

		return
	}

	if err = client.SetReadDeadline(time.Time{}); err != nil {
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), r.cfg.DialTimeout)
	defer cancel()

	addr, cellName, ok := r.target(ctx, serverName)
	if !ok {
		return
	}

	backend, err := r.dial(ctx, "tcp", addr)
	if err != nil {
		r.log.Warn("tether: sni router: cell unreachable", slog.String("cell", cellName), slog.String("address", addr),
			slog.Any("error", err))

		return
	}

	defer backend.Close()

	r.track(backend)
	defer r.untrack(backend)

	if _, err := backend.Write(hello); err != nil {
		return
	}

	splice(client, backend)
}

// target returns the address of the cell serverName routes to.
func (r *Router) target(ctx context.Context, serverName string) (addr, cellName string, ok bool) {
	cellName, found, err := r.hosts.CellOf(ctx, serverName)
	if err != nil {
		r.log.Warn("tether: sni router: hostname lookup failed", slog.String("server_name", serverName), slog.Any("error", err))

		return "", "", false
	}

	if !found {
		cellName = r.cfg.FallbackCell
	}

	if cellName == "" {
		r.log.Debug("tether: sni router: no tenant for the server name and no fallback cell", slog.String("server_name", serverName))

		return "", "", false
	}

	c, err := r.cells.Cell(ctx, cellName)
	if err != nil || c.Address == "" {
		r.log.Warn("tether: sni router: cell has no address", slog.String("cell", cellName), slog.Any("error", err))

		return "", "", false
	}

	return c.Address, cellName, true
}

// splice copies both ways until either side ends, then closes both.
func splice(a, b net.Conn) {
	done := make(chan struct{}, 2)

	cp := func(dst, src net.Conn) {
		// Either side ending, cleanly or not, ends the splice.
		if _, err := io.Copy(dst, src); err == nil {
			// Half close where the connection allows it, so a peer that
			// is finishing still gets the rest; the Closes below end it.
			if tc, ok := dst.(interface{ CloseWrite() error }); ok {
				_ = tc.CloseWrite() //nolint:errcheck // the connection closes next anyway
			}
		}

		done <- struct{}{}
	}

	go cp(a, b)
	go cp(b, a)

	<-done

	_ = a.Close()
	_ = b.Close()

	<-done
}

// errHelloRead stops the handshake once the ClientHello has been read.
var errHelloRead = errors.New("client hello read")

// readServerName reads conn up to the end of its TLS ClientHello and returns
// the server name it asks for ("" when it names none) and every byte read,
// to be replayed to the cell. It never writes to conn.
func readServerName(conn net.Conn) (serverName string, hello []byte, err error) {
	var (
		buf  bytes.Buffer
		name string
	)

	rec := &recordingConn{r: io.LimitReader(conn, maxHello), buf: &buf}

	err = tls.Server(rec, &tls.Config{
		GetConfigForClient: func(h *tls.ClientHelloInfo) (*tls.Config, error) {
			name = h.ServerName

			return nil, errHelloRead
		},
		MinVersion: tls.VersionTLS12,
	}).HandshakeContext(context.Background())
	if !errors.Is(err, errHelloRead) {
		if err == nil {
			err = errors.New("handshake finished without a ClientHello")
		}

		return "", nil, err
	}

	return name, buf.Bytes(), nil
}

// recordingConn is a net.Conn for crypto/tls that reads from r, keeps a copy
// of every byte read, and drops every write (the alert the aborted handshake
// sends never reaches the client).
type recordingConn struct {
	net.Conn

	r   io.Reader
	buf *bytes.Buffer
}

func (c *recordingConn) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.buf.Write(p[:n])

	return n, err
}

func (c *recordingConn) Write(p []byte) (int, error) { return len(p), nil }

func (c *recordingConn) Close() error { return nil }

func (c *recordingConn) SetDeadline(time.Time) error      { return nil }
func (c *recordingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *recordingConn) SetWriteDeadline(time.Time) error { return nil }

func (c *recordingConn) LocalAddr() net.Addr  { return &net.TCPAddr{} }
func (c *recordingConn) RemoteAddr() net.Addr { return &net.TCPAddr{} }
