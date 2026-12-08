// Package cluster runs Tether broker nodes as one cell over NATS and
// JetStream. This file holds the configuration and the names every node of a
// cell agrees on.
package cluster

import (
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Modes for Config.Mode.
const (
	// ModeEmbedded starts a nats-server with JetStream inside the broker
	// process.
	ModeEmbedded = "embedded"
	// ModeExternal connects to a NATS deployment you run yourself.
	ModeExternal = "external"
)

// Defaults for DefaultConfig.
const (
	// DefaultHeartbeat is how often a node renews its lease.
	DefaultHeartbeat = 2 * time.Second
	// DefaultLease is 24 s (ruling R48): a node fences after Lease/2 (12 s)
	// without a renew and is dead to its peers after Lease + 2 s (26 s).
	// Losing one NATS server costs a JetStream election of 4 to 9 s (the
	// raft election timeout of nats-server 2.15) for every stream and
	// bucket it led, the members bucket included, so the fence has to
	// outlast one; at the old 10 s lease an ordinary server loss fenced the
	// whole cell.
	DefaultLease = 24 * time.Second
	// DefaultPullHeartbeat is the idle heartbeat of the pull requests of a
	// node's log readers and control bus (Config.PullHeartbeat).
	DefaultPullHeartbeat = 2 * time.Second
	// DefaultLoadInterval is how often a node publishes its load report
	// (Config.LoadInterval).
	DefaultLoadInterval = 2 * time.Second
	// DefaultLogMaxAge is how long the QoS 1 and 2 log keeps a message: the
	// broker's default session expiry cap, 7 days.
	DefaultLogMaxAge = 7 * 24 * time.Hour
)

// maxReplicas is the ceiling for stream and bucket replicas the cell asks for.
const maxReplicas = 3

// Config is the cluster section of the broker configuration.
type Config struct {
	// Enabled turns clustering on. With it off nothing in this package runs and
	// the other fields are not checked.
	Enabled bool `yaml:"enabled" json:"enabled"`
	// NodeID names this node inside the cell. It becomes a KV key and a subject
	// token, so it is 1 to 64 bytes of [-_a-zA-Z0-9].
	NodeID string `yaml:"node_id" json:"node_id"`
	// Cell names the group of nodes that share sessions. Lowercase letters and
	// digits, 1 to 16 bytes. It is part of every stream and bucket name.
	Cell string `yaml:"cell" json:"cell"`
	// Mode is "embedded" (the default) or "external".
	Mode string `yaml:"mode" json:"mode"`
	// URLs are the NATS servers to connect to in external mode.
	URLs []string `yaml:"urls" json:"urls"`
	// Embedded configures the in-process server in embedded mode.
	Embedded EmbeddedConfig `yaml:"embedded" json:"embedded"`
	// Heartbeat is how often a node renews its lease and announces itself.
	Heartbeat time.Duration `yaml:"heartbeat" json:"heartbeat"`
	// Lease is how long a node's claim on its sessions lasts without a renew.
	// It must exceed twice the heartbeat. Keep Lease/2 above a JetStream
	// leader election (9 s at most), or losing one NATS server fences every
	// node.
	Lease time.Duration `yaml:"lease" json:"lease"`
	// Credentials is the path of a NATS credentials file (external mode).
	Credentials string `yaml:"credentials" json:"credentials"`
	// Replicas is the replica count for the log stream, the control stream and
	// the buckets. 0 means automatic: see Conn.Replicas. 1 to 3 pins it.
	Replicas int `yaml:"replicas" json:"replicas"`
	// NoDiscovery keeps the connection on the servers it was given: it ignores
	// the server URLs a NATS cluster advertises and tries the given ones in
	// order. Leave it off in production. A node that reaches NATS through a
	// proxy (the fault proxy in tests) sets it, or nats.go reconnects around
	// the proxy. With it on, the automatic replica count sees only the given
	// URLs, so set Replicas.
	NoDiscovery bool `yaml:"no_discovery" json:"no_discovery"`
	// LogMaxAge is how long the QoS 1 and 2 log keeps a message, the MaxAge
	// the cell's log stream is provisioned with. An offline session that
	// stays away longer loses what it missed past that age, whatever its
	// session expiry says. 0 means DefaultLogMaxAge.
	LogMaxAge time.Duration `yaml:"log_max_age" json:"log_max_age"`
	// PullHeartbeat is the idle heartbeat of the pull requests of the node's
	// long-lived consumers, its log readers (one per tenant with clients on
	// the node) and its control bus. A pull that never reaches its consumer
	// is noticed after two missed heartbeats, and the consumer is then made
	// again, so a lost pull costs about twice this. Each pending pull costs
	// one heartbeat message per interval while idle, and every one of them
	// recreates its consumer after a server pause of twice this, all at
	// once. Between 0 (exclusive) and half the 30 s pull expiry.
	// DefaultPullHeartbeat in DefaultConfig. Replays always use 1 s.
	PullHeartbeat time.Duration `yaml:"pull_heartbeat" json:"pull_heartbeat"`
	// LoadInterval is how often a node publishes its load report (per-tenant
	// connection counts and usage) to the cell. A report lives three times
	// this long, so a node that stops reporting drops out of its peers' view
	// on its own. Above 0 and at most Lease/3, so a report never outlives
	// the lease. DefaultLoadInterval in DefaultConfig.
	LoadInterval time.Duration `yaml:"load_interval" json:"load_interval"`
	// SplitSessions makes this node write sessions in the split layout: a
	// small ownership record on the session's key, and the state that
	// changes while the session runs (cursor, subscriptions, QoS 2) on its
	// own key next to it, so the owned-sessions watch only reads ownership
	// changes. Every node reads both layouts whatever this says, so nodes
	// can turn it on one at a time. Under a broker with Members the node
	// still writes sessions whole while any live node runs a release that
	// cannot read the split layout (Sessions.GateSplit), so an upgrade can
	// turn it on before the last old node is gone. Sessions already written
	// split stay split until they are written again, so do not go back to
	// such a release once it is on.
	SplitSessions bool `yaml:"split_sessions" json:"split_sessions"`
	// CursorCheckpoints stops this node writing the cursor of each session
	// that keeps up with its tenant's log. The node writes one checkpoint a
	// second instead, per group of tenants, with the lowest cursor of those
	// sessions in each tenant, and their records name it (FollowRecord). The
	// next owner of such a session folds the checkpoint into the record when
	// it takes it over. A session that falls behind, ends or changes is
	// written as before, and a following one is still written every 10
	// minutes, so a node that cannot read the checkpoint only replays more.
	// Every node reads checkpoints whatever this says. Under a broker with
	// Members the node starts following only while every live node can
	// read them (Checkpoints.Gate).
	CursorCheckpoints bool `yaml:"cursor_checkpoints" json:"cursor_checkpoints"`
	// SessionShards spreads the cell's sessions over this many buckets
	// (ShardBucket), each its own stream with its own leader, so session
	// writes are not bounded by one stream's compare-and-set rate. 0 and 1
	// keep the single sessions bucket. The cell settles it once: a node
	// configured above 1 writes the cell's layout when every live node can
	// read shards, and from then on every node follows the layout, whatever
	// its own setting (Sessions.StartShards). Sessions already in the single
	// bucket move to their shard when they are next acquired. There is no
	// way back to a release that cannot read shards once the layout is
	// written. At most MaxSessionShards.
	SessionShards int `yaml:"session_shards" json:"session_shards"`
	// PinnedTenants reserves this node for the tenants it lists, by Tether
	// tenant ID: a large tenant gets a set of nodes of its own, the nodes
	// that list it. Its clients belong on that set, so only those nodes run
	// its QoS 1 and 2 log readers, and the clients of every other tenant
	// belong on the nodes that list no tenant. A node announces the list in
	// its heartbeat, so the set is always the live nodes that list the
	// tenant: one that dies leaves it, and a set with no live node left
	// gives the tenant the whole cell. See Node and Home. Each ID is 1 to 64
	// bytes of [-_a-zA-Z0-9], listed once.
	PinnedTenants []string `yaml:"pinned_tenants" json:"pinned_tenants"`
	// Advertise is the address a client reaches this node at directly, past
	// the load balancer, such as "n1.mqtt.example.com:8883". Another node
	// that gets a 5.0 client which belongs here refuses it with CONNACK 0x9C
	// (use another server) and this as the Server Reference, and moves its
	// 5.0 clients that belong here the same way with a DISCONNECT. Empty: no
	// client is sent here, and a client that belongs here and lands
	// elsewhere is served where it landed. At most 512 bytes with no
	// whitespace or control characters.
	Advertise string `yaml:"advertise" json:"advertise"`
}

// maxAdvertise is the longest Config.Advertise.
const maxAdvertise = 512

// EmbeddedConfig configures the nats-server that embedded mode runs.
type EmbeddedConfig struct {
	// ServerName names the server inside a NATS cluster. It defaults to the
	// node ID.
	ServerName string `yaml:"server_name" json:"server_name"`
	// ClusterName names the NATS cluster. Leave it empty for a single server.
	ClusterName string `yaml:"cluster_name" json:"cluster_name"`
	// Listen is the client listen address, "host:port". The default is
	// "127.0.0.1:-1" (loopback, random port): the broker connects in-process,
	// so the port only matters for tools you point at the server.
	Listen string `yaml:"listen" json:"listen"`
	// ClusterListen is the route listen address, "host:port". Required when
	// ClusterName or Routes is set.
	ClusterListen string `yaml:"cluster_listen" json:"cluster_listen"`
	// Routes are the route URLs ("nats://host:port") of the other servers. List
	// every other server: JetStream sizes its meta group from the route count.
	Routes []string `yaml:"routes" json:"routes"`
	// StoreDir is the JetStream storage directory.
	StoreDir string `yaml:"store_dir" json:"store_dir"`
	// User and Password, when set, are required of every client and every
	// route of the embedded server: the broker's own connection, any tool
	// you point at Listen, and the other servers of the cell, which must be
	// given the same pair. They go into each route URL that carries none.
	User     string `yaml:"user" json:"user"`
	Password string `yaml:"password" json:"password"`
	// Insecure lets Listen or ClusterListen bind an address other than
	// loopback with no User and Password. Anyone who reaches such a port can
	// then read and write every tenant's traffic, or join the cell as a
	// route. Without it, Validate refuses that config.
	Insecure bool `yaml:"insecure" json:"insecure"`
}

// DefaultConfig returns a disabled embedded configuration with the default
// timings.
func DefaultConfig() Config {
	return Config{
		Mode:      ModeEmbedded,
		Heartbeat: DefaultHeartbeat,
		Lease:     DefaultLease,
		LogMaxAge: DefaultLogMaxAge,

		PullHeartbeat: DefaultPullHeartbeat,
		LoadInterval:  DefaultLoadInterval,
	}
}

// Validate checks the configuration. A disabled configuration is always valid.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}

	if err := checkNodeID(c.NodeID); err != nil {
		return err
	}

	if err := checkCell(c.Cell); err != nil {
		return err
	}

	switch c.Mode {
	case ModeEmbedded:
		if err := c.Embedded.validate(); err != nil {
			return err
		}
	case ModeExternal:
		if len(c.URLs) == 0 {
			return errors.New("cluster: external mode needs at least one url")
		}

		for _, u := range c.URLs {
			if strings.TrimSpace(u) == "" {
				return errors.New("cluster: empty url")
			}
		}
	default:
		return fmt.Errorf("cluster: mode %q must be %q or %q", c.Mode, ModeEmbedded, ModeExternal)
	}

	if c.Heartbeat <= 0 {
		return errors.New("cluster: heartbeat must be positive")
	}

	if c.Lease <= 2*c.Heartbeat {
		return fmt.Errorf("cluster: lease %s must exceed twice the heartbeat (%s)", c.Lease, 2*c.Heartbeat)
	}

	if c.Replicas < 0 || c.Replicas > maxReplicas {
		return fmt.Errorf("cluster: replicas %d must be 0 (auto) to %d", c.Replicas, maxReplicas)
	}

	if c.PullHeartbeat <= 0 || c.PullHeartbeat > maxPullHeartbeat {
		return fmt.Errorf("cluster: pull_heartbeat %s must be above 0 and at most %s, half the pull expiry", c.PullHeartbeat, maxPullHeartbeat)
	}

	// A report lives loadReportLifetimes intervals. One that outlived the
	// lease would still count a dead node's connections after the cell
	// reclaimed its sessions, when the takeover rescue no longer applies.
	if c.LoadInterval <= 0 || loadReportLifetimes*c.LoadInterval > c.Lease {
		return fmt.Errorf("cluster: load_interval %s must be above 0 and at most a third of the lease (%s): a report lives three intervals",
			c.LoadInterval, c.Lease/loadReportLifetimes)
	}

	if err := checkPins(c.PinnedTenants); err != nil {
		return err
	}

	if err := checkAdvertise(c.Advertise); err != nil {
		return err
	}

	if c.LogMaxAge < 0 {
		return fmt.Errorf("cluster: log_max_age %s must not be negative", c.LogMaxAge)
	}

	if c.SessionShards < 0 || c.SessionShards > MaxSessionShards {
		return fmt.Errorf("cluster: session_shards %d must be 0 to %d", c.SessionShards, MaxSessionShards)
	}

	if c.LogMaxAge > 0 && c.LogMaxAge < logDuplicateWindow {
		// JetStream refuses a stream whose MaxAge is under its duplicate
		// window, and Provision would fail with its opaque error.
		return fmt.Errorf("cluster: log_max_age %s must be at least the log's %s duplicate window (0 for the default)",
			c.LogMaxAge, logDuplicateWindow)
	}

	return nil
}

// LogAge is LogMaxAge, or DefaultLogMaxAge when that is 0.
func (c Config) LogAge() time.Duration {
	if c.LogMaxAge == 0 {
		return DefaultLogMaxAge
	}

	return c.LogMaxAge
}

func (e EmbeddedConfig) validate() error {
	if e.StoreDir == "" {
		return errors.New("cluster: embedded mode needs embedded.store_dir")
	}

	if (e.ClusterName != "" || len(e.Routes) > 0) && e.ClusterListen == "" {
		return errors.New("cluster: embedded.cluster_listen is required with cluster_name or routes")
	}

	if len(e.Routes) > 0 && e.ClusterName == "" {
		return errors.New("cluster: embedded.cluster_name is required with routes")
	}

	if (e.User == "") != (e.Password == "") {
		return errors.New("cluster: embedded.user and embedded.password go together")
	}

	return e.checkExposure()
}

// checkExposure refuses a listen address other than loopback when the server
// would take anyone: no User and Password, and no Insecure.
func (e EmbeddedConfig) checkExposure() error {
	if e.User != "" || e.Insecure {
		return nil
	}

	addrs := map[string]string{"embedded.listen": e.Listen}
	if e.ClusterName != "" {
		addrs["embedded.cluster_listen"] = e.ClusterListen
	}

	for _, key := range []string{"embedded.listen", "embedded.cluster_listen"} {
		addr, ok := addrs[key]
		if !ok || addr == "" {
			continue
		}

		if !loopback(addr) {
			return fmt.Errorf("cluster: %s %q is not a loopback address: set embedded.user and embedded.password "+
				"(or embedded.insecure: true to accept anyone who reaches it)", key, addr)
		}
	}

	return nil
}

// loopback reports whether the host of "host:port" is a loopback address. An
// empty host binds every interface, so it is not; neither is an address that
// does not parse.
func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}

	if strings.EqualFold(host, "localhost") {
		return true
	}

	ip := net.ParseIP(host)

	return ip != nil && ip.IsLoopback()
}

func checkNodeID(id string) error {
	if id == "" {
		return errors.New("cluster: node_id is required")
	}

	if len(id) > 64 {
		return fmt.Errorf("cluster: node_id is %d bytes, the limit is 64", len(id))
	}

	for i := range len(id) {
		if !tokenByte(id[i]) {
			return fmt.Errorf("cluster: node_id %q may only hold letters, digits, '-' and '_'", id)
		}
	}

	return nil
}

// checkPins checks Config.PinnedTenants: each a token of 1 to 64 bytes,
// listed once.
func checkPins(ids []string) error {
	seen := make(map[string]struct{}, len(ids))

	for _, id := range ids {
		if id == "" || len(id) > 64 {
			return fmt.Errorf("cluster: pinned_tenants entry %q must be 1 to 64 bytes", id)
		}

		for i := range len(id) {
			if !tokenByte(id[i]) {
				return fmt.Errorf("cluster: pinned_tenants entry %q may only hold letters, digits, '-' and '_'", id)
			}
		}

		if _, dup := seen[id]; dup {
			return fmt.Errorf("cluster: pinned_tenants lists %q twice", id)
		}

		seen[id] = struct{}{}
	}

	return nil
}

// checkAdvertise checks Config.Advertise: empty, or at most maxAdvertise
// bytes of valid UTF-8 with no whitespace or control characters, since it
// goes out as an MQTT 5 Server Reference.
func checkAdvertise(addr string) error {
	if addr == "" {
		return nil
	}

	if len(addr) > maxAdvertise {
		return fmt.Errorf("cluster: advertise is %d bytes, the limit is %d", len(addr), maxAdvertise)
	}

	if !utf8.ValidString(addr) || strings.IndexFunc(addr, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return fmt.Errorf("cluster: advertise %q must be valid UTF-8 with no whitespace or control characters", addr)
	}

	return nil
}

func checkCell(cell string) error {
	if cell == "" {
		return errors.New("cluster: cell is required")
	}

	if len(cell) > 16 {
		return fmt.Errorf("cluster: cell is %d bytes, the limit is 16", len(cell))
	}

	for i := range len(cell) {
		c := cell[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return fmt.Errorf("cluster: cell %q may only hold lowercase letters and digits", cell)
		}
	}

	return nil
}

func tokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_'
}

// LogStream is the QoS 1 and 2 message log stream.
func (c Config) LogStream() string { return "TETHER_LOG_" + strings.ToUpper(c.Cell) }

// ControlStream is the stream for control messages between nodes.
func (c Config) ControlStream() string { return "TETHER_CTL_" + strings.ToUpper(c.Cell) }

// SessionsBucket is the KV bucket of session ownership and state.
func (c Config) SessionsBucket() string { return "tether-sessions-" + strings.ToLower(c.Cell) }

// ShardBucket is shard i of a sessions bucket split into n shards
// (Config.SessionShards).
func (c Config) ShardBucket(n, i int) string {
	return c.SessionsBucket() + "-" + strconv.Itoa(n) + "-" + strconv.Itoa(i)
}

// RetainedBucket is the KV bucket of retained messages.
func (c Config) RetainedBucket() string { return "tether-retained-" + strings.ToLower(c.Cell) }

// MembersBucket is the KV bucket of live nodes, keyed by node ID.
func (c Config) MembersBucket() string { return "tether-members-" + strings.ToLower(c.Cell) }

// LoadBucket is the KV bucket of per-node load reports, keyed by node ID.
func (c Config) LoadBucket() string { return "tether-load-" + strings.ToLower(c.Cell) }

// CursorsBucket is the KV bucket of cursor checkpoints, keyed by node,
// start time and part (Checkpoints).
func (c Config) CursorsBucket() string { return "tether-cursors-" + strings.ToLower(c.Cell) }
