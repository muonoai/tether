package broker

import (
	"container/list"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mqtt "github.com/muonoai/tether/internal/mochi"

	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/topic"
)

// The claim-check (design, "Large payloads").
//
// In a cell, a payload over its tenant's threshold does not travel through
// JetStream. A QoS 1 or 2 publish's payload goes to the claim store first, and
// the log entry carries a cluster.Claim (the object's key, size and SHA-256)
// instead of the bytes; a retained message's payload goes there too, and the
// retained bucket keeps the claim. Whatever reads the entry back (a node's
// reader, a session's replay, a shared group's consumer, a resumed session's
// deliveries in flight, a retained load or watch) fetches the payload before
// mochi sees the message, so a subscriber only ever gets the original bytes.
//
// Objects live under two prefixes, each with the tenant in the key, and a
// claim is honoured only for the tenant whose log or bucket holds it:
//
//	log/<YYYYMMDDHH>/<tenant>/<id>   a log entry's payload, by the UTC hour it was stored
//	ret/<tenant>/<id>                a retained message's payload
//
// A log object is kept as long as the log can hand out its claim: the log is a
// limits stream that drops entries after Config.LogAge whatever the cursors
// say, and a session whose cursor is behind the log's first entry has lost
// those messages anyway. So once a whole hour of objects is older than LogAge
// plus claimLogMargin, every cursor that could still read their entries has
// passed them, and the sweeper deletes the hour. A retained object is kept
// while the bucket names it: the sweeper deletes the ones no retained value
// of their tenant refers to (replaced, cleared, expired, or a write that
// failed) once they are older than RetainedGrace. One node sweeps at a time,
// the live node with the lowest ID.

// DefaultClaimThreshold is the payload size above which a message goes to the
// claim store when neither the tenant (tenant.Limits.ClaimThreshold) nor
// Claims.Threshold says otherwise: 512 KiB.
const DefaultClaimThreshold = 512 << 10

const (
	// defaultClaimFetchTimeout bounds one fetch from the claim store.
	defaultClaimFetchTimeout = 5 * time.Second
	// defaultClaimSweep is how often the sweeper runs.
	defaultClaimSweep = 10 * time.Minute
	// defaultRetainedGrace is how old a retained object must be before the
	// sweeper may take it for unreferenced: far more than a retained write
	// is retried for (retainedRetryWindow).
	defaultRetainedGrace = 10 * time.Minute
	// defaultClaimCache bounds the bytes of fetched payloads a node keeps,
	// so many sessions replaying one message fetch it once.
	defaultClaimCache = 64 << 20
	// claimLogMargin is what the sweeper keeps beyond LogAge, over the
	// hour a key is named by: a publish may be appended up to claimRefresh
	// after its object was stored, and clocks differ.
	claimLogMargin = 2 * time.Hour
	// claimRefresh is the oldest object a retried append may still name.
	// Past it the payload is stored again under a fresh key, so no entry
	// names an object the sweeper takes for older than the entry.
	claimRefresh = 30 * time.Minute
	// claimHour is the layout of the hour in a log object's key.
	claimHour = "2006010215"
)

// Claim key prefixes.
const (
	claimLogPrefix = "log/"
	claimRetPrefix = "ret/"
)

// ClaimStore is the object storage the claim-check keeps payloads in. The
// broker names every object; tenantID is the tenant whose payload it is, for a
// store that keeps tenants apart further (a key per tenant). Implementations
// must be safe for concurrent use. The extension's is trove (S3 or local
// disk, compressed and encrypted).
type ClaimStore interface {
	// Put stores payload under key, replacing what is there.
	Put(ctx context.Context, tenantID, key string, payload []byte) error
	// Get returns the payload stored under key. A key that holds nothing
	// gives an error wrapping tether.ErrNotFound.
	Get(ctx context.Context, tenantID, key string) ([]byte, error)
	// Delete removes key. A key that holds nothing is not an error.
	Delete(ctx context.Context, key string) error
	// List calls fn for every object whose key starts with prefix, in any
	// order, until fn returns an error, which List returns.
	List(ctx context.Context, prefix string, fn func(ClaimObject) error) error
	// Dirs returns the distinct key prefixes one "/" deeper than prefix
	// (prefix "log/" gives "log/2026120714/" and so on), each ending in "/".
	Dirs(ctx context.Context, prefix string) ([]string, error)
}

// ClaimObject is one object a ClaimStore lists.
type ClaimObject struct {
	Key      string
	Modified time.Time
}

// Claims turns the claim-check on in a cell (Cluster.Claims). Outside a cell
// there is no log to keep payloads out of, and the broker ignores it.
type Claims struct {
	// Store holds the payloads. Required.
	Store ClaimStore

	// Threshold is the payload size in bytes above which a message is
	// claim-checked when its tenant's tenant.Limits.ClaimThreshold is zero.
	// Zero means DefaultClaimThreshold.
	Threshold int

	// FetchTimeout bounds one fetch. Zero means 5 s.
	FetchTimeout time.Duration

	// SweepInterval is how often the lowest live node deletes the objects
	// no reader can need any more. Zero means 10 minutes; negative turns
	// the sweeper off.
	SweepInterval time.Duration

	// RetainedGrace is how old an object no retained message refers to
	// must be before the sweeper deletes it. Zero means 10 minutes.
	RetainedGrace time.Duration

	// CacheBytes bounds the fetched payloads a node keeps in memory. Zero
	// means 64 MiB; negative keeps none.
	CacheBytes int64
}

var (
	// errClaimForeign: a claim whose key names another tenant than the log
	// or bucket entry that carries it. It is never fetched.
	errClaimForeign = errors.New("tether/broker: claim names another tenant's object")
	// errClaimMismatch: the bytes fetched are not the ones published.
	errClaimMismatch = errors.New("tether/broker: claim-checked payload does not match its claim")
	// errClaimStore: the claim store failed. It is retried.
	errClaimStore = errors.New("tether/broker: claim store")
)

// claimNode is the claim-check side of a cluster node, embedded in
// clusterNode. claims is nil when the claim-check is off.
type claimNode struct {
	claims *Claims

	// thresholds holds, per tenant ID, the newest tenant.Limits.ClaimThreshold
	// this node has seen (claimLimit), from CONNECTs and tenant updates.
	thresholds sync.Map

	cache *claimCache

	claimSweepCancel context.CancelFunc
	claimSweepDone   chan struct{}

	// retainedClaimDown is when (unix nanoseconds) a retained fetch last
	// failed, 0 after one worked (fetchRetained).
	retainedClaimDown atomic.Int64

	// now is the clock of keys and the sweeper; tests move it.
	now func() time.Time

	// Counters for tests: objects stored, payloads fetched from the store
	// (cache misses), fetches that failed, objects the sweeper deleted.
	claimPuts, claimFetches, claimFetchErrors, claimSwept atomic.Uint64
}

// claimLimit is a tenant's threshold as of its snapshot's UpdatedAt.
type claimLimit struct {
	threshold int
	at        time.Time
}

// initClaims checks c and fills its defaults. nil c is the claim-check off.
func (cn *claimNode) initClaims(c *Claims) error {
	cn.now = time.Now

	if c == nil {
		return nil
	}

	if c.Store == nil {
		return invalid("deps.Cluster.Claims.Store is required")
	}

	if c.Threshold < 0 || c.FetchTimeout < 0 || c.RetainedGrace < 0 {
		return invalid("deps.Cluster.Claims: threshold, fetch timeout and retained grace must not be negative")
	}

	cc := *c

	if cc.Threshold == 0 {
		cc.Threshold = DefaultClaimThreshold
	}

	if cc.FetchTimeout == 0 {
		cc.FetchTimeout = defaultClaimFetchTimeout
	}

	if cc.SweepInterval == 0 {
		cc.SweepInterval = defaultClaimSweep
	}

	if cc.RetainedGrace == 0 {
		cc.RetainedGrace = defaultRetainedGrace
	}

	if cc.CacheBytes == 0 {
		cc.CacheBytes = defaultClaimCache
	}

	cn.claims = &cc
	cn.cache = newClaimCache(max(cc.CacheBytes, 0))

	return nil
}

// noteTenant records t's claim threshold, unless a newer snapshot of the
// tenant was recorded already.
func (n *clusterNode) noteTenant(t *tenant.Tenant) {
	if n.claims == nil || t == nil {
		return
	}

	key := t.ID.String()
	l := claimLimit{threshold: t.Limits.ClaimThreshold, at: t.UpdatedAt}

	for {
		old, loaded := n.thresholds.LoadOrStore(key, l)
		if !loaded {
			return
		}

		if prev, ok := old.(claimLimit); ok && prev.at.After(l.at) || n.thresholds.CompareAndSwap(key, old, l) {
			return
		}
	}
}

// claimThreshold is the payload size above which tenantID's messages are
// claim-checked: its own threshold when this node knows one, else the
// broker's.
func (n *clusterNode) claimThreshold(tenantID string) int {
	if v, ok := n.thresholds.Load(tenantID); ok {
		if l, ok := v.(claimLimit); ok && l.threshold > 0 {
			return l.threshold
		}
	}

	return n.claims.Threshold
}

// shouldClaim reports whether a payload of size bytes of tenantID goes to the
// claim store.
func (n *clusterNode) shouldClaim(tenantID string, size int) bool {
	return n.claims != nil && size > n.claimThreshold(tenantID)
}

// claimTenant returns the tenant a claim key belongs to.
func claimTenant(key string) (string, bool) {
	switch {
	case strings.HasPrefix(key, claimLogPrefix):
		parts := strings.Split(key, "/")
		if len(parts) == 4 && parts[2] != "" && parts[3] != "" {
			return parts[2], true
		}
	case strings.HasPrefix(key, claimRetPrefix):
		parts := strings.Split(key, "/")
		if len(parts) == 3 && parts[1] != "" && parts[2] != "" {
			return parts[1], true
		}
	}

	return "", false
}

// newClaim is the claim of payload under key.
func newClaim(key string, payload []byte) cluster.Claim {
	sum := sha256.Sum256(payload)

	return cluster.Claim{Key: key, Size: int64(len(payload)), Sum: hex.EncodeToString(sum[:])}
}

// storeClaim puts payload into the claim store under a new key of the kind
// prefix names (claimLogPrefix, claimRetPrefix) and returns its claim. The
// payload goes into this node's cache too: the node's own reader and
// retained watch get it back first. An error wraps errClaimStore.
func (n *clusterNode) storeClaim(ctx context.Context, prefix, tenantID string, payload []byte) (cluster.Claim, time.Time, error) {
	now := n.now()

	var key string
	if prefix == claimLogPrefix {
		key = claimLogPrefix + now.UTC().Format(claimHour) + "/" + tenantID + "/" + rand.Text()
	} else {
		key = claimRetPrefix + tenantID + "/" + rand.Text()
	}

	if err := n.claims.Store.Put(ctx, tenantID, key, payload); err != nil {
		return cluster.Claim{}, now, fmt.Errorf("%w: put %s: %w", errClaimStore, key, err)
	}

	n.claimPuts.Add(1)
	n.cache.put(key, payload)

	return newClaim(key, payload), now, nil
}

// fetchClaim returns the payload c names for a message of tenantID, from the
// cache or the store, checked against c's size and sum. A claim of another
// tenant's object is errClaimForeign and is never fetched; other errors are
// worth a retry.
func (n *clusterNode) fetchClaim(ctx context.Context, tenantID string, c cluster.Claim) ([]byte, error) {
	if owner, ok := claimTenant(c.Key); !ok || owner != tenantID {
		return nil, fmt.Errorf("%w: %q in tenant %s", errClaimForeign, c.Key, tenantID)
	}

	if data, ok := n.cache.get(c.Key); ok {
		return data, nil
	}

	data, err := n.cache.do(c.Key, func() ([]byte, error) {
		fctx, cancel := context.WithTimeout(ctx, n.claims.FetchTimeout)
		defer cancel()

		n.claimFetches.Add(1)

		data, err := n.claims.Store.Get(fctx, tenantID, c.Key)
		if err != nil {
			return nil, fmt.Errorf("%w: get %s: %w", errClaimStore, c.Key, err)
		}

		if int64(len(data)) != c.Size || newClaim(c.Key, data).Sum != c.Sum {
			return nil, fmt.Errorf("%w: %s", errClaimMismatch, c.Key)
		}

		return data, nil
	})
	if err != nil {
		n.claimFetchErrors.Add(1)

		return nil, err
	}

	return data, nil
}

// resolveClaim gives m its payload back when it carries a claim. m must be
// the tenant's (the caller checked m.Tenant).
func (n *clusterNode) resolveClaim(ctx context.Context, m *cluster.LogMessage) error {
	if m.Claim.IsZero() {
		return nil
	}

	if n.claims == nil {
		// A node without the claim-check in a cell whose other nodes
		// have it: it cannot deliver the message.
		return fmt.Errorf("%w: a claim-checked message reached a node without a claim store", errClaimStore)
	}

	data, err := n.fetchClaim(ctx, m.Tenant, m.Claim)
	if err != nil {
		return err
	}

	m.Payload, m.Claim = data, cluster.Claim{}

	return nil
}

// payloadSize is the size of m's payload, wherever it is.
func payloadSize(m *cluster.LogMessage) int {
	if !m.Claim.IsZero() {
		return int(m.Claim.Size)
	}

	return len(m.Payload)
}

// startClaimSweep starts the sweeper when the claim-check is on and its
// interval is positive. Called once, from Start.
func (n *clusterNode) startClaimSweep() {
	if n.claims == nil || n.claims.SweepInterval < 0 {
		return
	}

	ctx, cancel := context.WithCancel(context.Background())
	n.claimSweepCancel, n.claimSweepDone = cancel, make(chan struct{})

	go func() {
		defer close(n.claimSweepDone)

		tick := time.NewTicker(n.claims.SweepInterval)
		defer tick.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}

			if n.Members != nil && !n.Members.IsLeaderFor("") {
				continue // another node sweeps
			}

			n.sweepClaims(ctx)
		}
	}()
}

// stopClaimSweep stops the sweeper and waits for it. Safe when none runs.
func (n *clusterNode) stopClaimSweep() {
	if n.claimSweepCancel == nil {
		return
	}

	n.claimSweepCancel()
	<-n.claimSweepDone
}

// sweepClaims deletes the log objects of every hour that ended more than
// LogAge plus claimLogMargin ago, and the retained objects older than
// RetainedGrace that their tenant's retained messages no longer name. A
// failure is logged; the next sweep goes on from where the store is.
func (n *clusterNode) sweepClaims(ctx context.Context) {
	if err := n.sweepLogClaims(ctx); err != nil && ctx.Err() == nil {
		n.log.Warn("tether: sweeping claim-checked log payloads failed", slog.Any("error", err))
	}

	if err := n.sweepRetainedClaims(ctx); err != nil && ctx.Err() == nil {
		n.log.Warn("tether: sweeping claim-checked retained payloads failed", slog.Any("error", err))
	}
}

// sweepLogClaims deletes the log objects no cursor can need.
func (n *clusterNode) sweepLogClaims(ctx context.Context) error {
	cutoff := n.now().Add(-(n.Config.LogAge() + claimLogMargin))

	hours, err := n.claims.Store.Dirs(ctx, claimLogPrefix)
	if err != nil {
		return err
	}

	for _, dir := range hours {
		h, err := time.Parse(claimHour, strings.TrimSuffix(strings.TrimPrefix(dir, claimLogPrefix), "/"))
		if err != nil || !h.Add(time.Hour).Before(cutoff) {
			continue // not an hour of ours, or not old enough
		}

		err = n.claims.Store.List(ctx, dir, func(o ClaimObject) error {
			return n.deleteClaim(ctx, o.Key)
		})
		if err != nil {
			return err
		}
	}

	return nil
}

// sweepRetainedClaims deletes the retained objects nothing names.
func (n *clusterNode) sweepRetainedClaims(ctx context.Context) error {
	cutoff := n.now().Add(-n.claims.RetainedGrace)
	old := make(map[string][]string) // by tenant

	err := n.claims.Store.List(ctx, claimRetPrefix, func(o ClaimObject) error {
		if t, ok := claimTenant(o.Key); ok && o.Modified.Before(cutoff) {
			old[t] = append(old[t], o.Key)
		}

		return nil
	})
	if err != nil {
		return err
	}

	for tenantID, keys := range old {
		msgs, err := n.Retained.Load(ctx, tenantID)
		if err != nil {
			return fmt.Errorf("load the retained messages of %s: %w", tenantID, err)
		}

		named := make(map[string]struct{}, len(msgs))
		for _, m := range msgs {
			if !m.Claim.IsZero() {
				named[m.Claim.Key] = struct{}{}
			}
		}

		for _, key := range keys {
			if _, ok := named[key]; ok {
				continue
			}

			if err := n.deleteClaim(ctx, key); err != nil {
				return err
			}
		}
	}

	return nil
}

func (n *clusterNode) deleteClaim(ctx context.Context, key string) error {
	if err := n.claims.Store.Delete(ctx, key); err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}

	n.cache.drop(key)
	n.claimSwept.Add(1)

	return nil
}

// claimCache keeps recently stored or fetched payloads, up to max bytes,
// least recently used out first, and runs one fetch per key at a time.
type claimCache struct {
	mu     sync.Mutex
	max    int64
	size   int64
	order  *list.List // of *claimEntry, most recent at the front
	items  map[string]*list.Element
	flight map[string]*claimCall
}

type claimEntry struct {
	key  string
	data []byte
}

type claimCall struct {
	done chan struct{}
	data []byte
	err  error
}

func newClaimCache(maxBytes int64) *claimCache {
	return &claimCache{
		max: maxBytes, order: list.New(),
		items: make(map[string]*list.Element), flight: make(map[string]*claimCall),
	}
}

func (c *claimCache) get(key string) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.items[key]
	if !ok {
		return nil, false
	}

	c.order.MoveToFront(e)

	return entryOf(e).data, true
}

// entryOf is the entry an element of the cache's list holds.
func entryOf(e *list.Element) *claimEntry {
	if ent, ok := e.Value.(*claimEntry); ok {
		return ent
	}

	return &claimEntry{}
}

// put keeps data under key. A payload over a quarter of the bound is not
// kept: one would push out everything else.
func (c *claimCache) put(key string, data []byte) {
	size := int64(len(data))

	c.mu.Lock()
	defer c.mu.Unlock()

	if size > c.max/4 {
		return
	}

	if e, ok := c.items[key]; ok {
		c.order.MoveToFront(e)

		return
	}

	c.items[key] = c.order.PushFront(&claimEntry{key: key, data: data})
	c.size += size

	for c.size > c.max {
		last := c.order.Back()
		ent := entryOf(last)

		c.order.Remove(last)
		delete(c.items, ent.key)
		c.size -= int64(len(ent.data))
	}
}

func (c *claimCache) drop(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.items[key]; ok {
		ent := entryOf(e)

		c.order.Remove(e)
		delete(c.items, key)
		c.size -= int64(len(ent.data))
	}
}

// do runs fetch for key unless one runs already, whose outcome it then
// shares, and keeps what it fetched.
func (c *claimCache) do(key string, fetch func() ([]byte, error)) ([]byte, error) {
	c.mu.Lock()

	if call, ok := c.flight[key]; ok {
		c.mu.Unlock()
		<-call.done

		return call.data, call.err
	}

	call := &claimCall{done: make(chan struct{})}
	c.flight[key] = call
	c.mu.Unlock()

	call.data, call.err = fetch()

	if call.err == nil {
		c.put(key, call.data)
	}

	c.mu.Lock()
	delete(c.flight, key)
	c.mu.Unlock()
	close(call.done)

	return call.data, call.err
}

// Delivery of claim-checked messages (claimLive is the reader's; replays,
// shared groups and resumed deliveries call resolveClaim themselves).
const (
	// claimLiveAttempts is how many times the reader tries a fetch before
	// it leaves the message to the sessions' replays.
	claimLiveAttempts = 2
	// claimLiveRetry is the wait between those tries.
	claimLiveRetry = 100 * time.Millisecond
)

// claimLive prepares a claim-checked message the tenant's reader hands
// deliverLog (tt.mu held). deliver is false when the message is not to be
// injected: nobody on this node subscribes to it live (sessions replaying
// fetch it themselves), its claim names another tenant (dropped, like any
// message that is not the tenant's), or its payload could not be fetched.
// In that last case every live session it matches goes back to replaying
// from just below it (holdForClaim), so the session never acks it unseen,
// gets nothing after it first, and its replay fetches it again (err is the
// fetch's, for the reader's log). A subscriber with no cursor (a clean
// session) misses it, as it would miss a message its node could not inject.
func (n *clusterNode) claimLive(tt *tenantTrack, m *cluster.LogMessage) (deliver bool, err error) {
	if n.mochi != nil {
		subs := n.mochi.Topics.Subscribers(topic.Namespace(m.Tenant, m.Topic))
		if len(subs.Subscriptions) == 0 && len(subs.InlineSubscriptions) == 0 {
			return false, nil
		}
	}

	for attempt := range claimLiveAttempts {
		if attempt > 0 {
			time.Sleep(claimLiveRetry)
		}

		err = n.resolveClaim(context.Background(), m)
		if err == nil || errors.Is(err, errClaimForeign) {
			break
		}
	}

	switch {
	case err == nil:
		return true, nil
	case errors.Is(err, errClaimForeign):
		n.log.Warn("tether: log message dropped, its claim names another tenant", slog.String("tenant", m.Tenant),
			slog.Uint64("seq", m.Seq), slog.Any("error", err))

		return false, nil
	default:
		n.log.Warn("tether: claim-checked payload not fetched, its sessions replay it", slog.String("tenant", m.Tenant),
			slog.Uint64("seq", m.Seq), slog.Any("error", err))
		n.holdForClaim(tt, m)

		return false, err
	}
}

// holdForClaim takes every live session of tt that m matches out of mochi's
// index at once, with its cursor pinned below m, and starts its replay, which
// fetches m again (with backoff) before anything after it. It is done here,
// under the tenant's lock, rather than by an asynchronous repin as for a
// full inflight map, so the reader's next message cannot reach the session
// first. tt.mu is held.
func (n *clusterNode) holdForClaim(tt *tenantTrack, m *cluster.LogMessage) {
	type held struct {
		s  *session
		cl *mqtt.Client
	}

	var replay []held

	for s := range tt.sessions {
		cl := n.client(s)
		if cl == nil {
			continue
		}

		if _, _, ok := s.match(cl, m.Topic); !ok {
			continue
		}

		s.mu.Lock()
		live := s.mode == modeLive

		if live {
			s.pinLocked(m.Seq - 1)
		}
		s.mu.Unlock()

		if !live {
			continue
		}

		if cl, ok := n.b.repinLocked(s); ok {
			replay = append(replay, held{s, cl})
		}
	}

	for _, h := range replay {
		n.repins.Add(1)

		go n.b.startReplay(h.s, h.cl)
	}
}

// resolveClaims fetches the payload of every claim-checked message in msgs,
// which are tenantID's. A message whose claim names another tenant is
// removed; any other failure is returned.
func (n *clusterNode) resolveClaims(ctx context.Context, tenantID string, msgs map[uint64]cluster.LogMessage) error {
	for seq, m := range msgs {
		if m.Claim.IsZero() {
			continue
		}

		m.Tenant = tenantID

		err := n.resolveClaim(ctx, &m)

		switch {
		case errors.Is(err, errClaimForeign):
			n.log.Warn("tether: log message dropped, its claim names another tenant", slog.String("tenant", tenantID),
				slog.Uint64("seq", seq), slog.Any("error", err))
			delete(msgs, seq)
		case err != nil:
			return fmt.Errorf("tether/broker: fetch the claim-checked payload of a delivery in flight: %w", err)
		default:
			msgs[seq] = m
		}
	}

	return nil
}

// Retained messages.
const (
	// claimRetainedRetry and claimRetainedRetryMax pace the background
	// fetches of a retained payload that could not be fetched, doubling.
	claimRetainedRetry    = time.Second
	claimRetainedRetryMax = 30 * time.Second
	// claimDownFor is how long after a retained fetch failed the watch
	// leaves the next ones to the background at once, so a store that is
	// down does not hold a tenant's load up for a fetch timeout per topic.
	claimDownFor = 5 * time.Second
)

// fetchRetained returns msg, a claim-checked retained message c's watch
// reported for the namespaced topic ns, with its payload. When the payload
// cannot be fetched now it reports false, after clearing ns from the cache
// (a stale message must not stand in for the new one) and starting a retry in
// the background, which applies the message once fetched unless a later
// report for ns came first. A claim of another tenant's object is dropped.
func (n *clusterNode) fetchRetained(c *retainedCache, ns string, msg *cluster.LogMessage) (*cluster.LogMessage, bool) {
	m := *msg
	m.Tenant = c.tenant

	var err error

	if down := n.retainedClaimDown.Load(); down == 0 || n.now().UnixNano()-down > int64(claimDownFor) {
		if err = n.resolveClaim(n.retCtx, &m); err == nil {
			return &m, true
		}
	} else {
		err = fmt.Errorf("%w: the store failed a moment ago", errClaimStore)
	}

	if errors.Is(err, errClaimForeign) {
		n.log.Warn("tether: retained message dropped, its claim names another tenant", slog.String("tenant", c.tenant),
			slog.String("topic", ns), slog.Any("error", err))

		return nil, false
	}

	n.retainedClaimDown.Store(n.now().UnixNano())
	n.log.Warn("tether: claim-checked retained payload not fetched, retrying in the background",
		slog.String("tenant", c.tenant), slog.String("topic", ns), slog.Any("error", err))

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.stopped {
		return nil, false
	}

	if c.claimWait == nil {
		c.claimWait = make(map[string]uint64)
	}

	c.claimWait[ns] = m.Seq
	delete(c.view, ns)
	setRetained(n.mochi, clearedPacket(ns))

	go n.retryRetained(c, ns, m)

	return nil, false
}

// retryRetained fetches the payload of m, the report c's watch last made for
// ns, with backoff, and applies it once it has it, for as long as no later
// report for ns came and the cache runs.
func (n *clusterNode) retryRetained(c *retainedCache, ns string, m cluster.LogMessage) {
	delay := claimRetainedRetry

	for {
		select {
		case <-n.retCtx.Done():
			return
		case <-time.After(delay):
		}

		delay = min(2*delay, claimRetainedRetryMax)

		c.mu.Lock()
		rev, waiting := c.claimWait[ns]
		current := waiting && rev == m.Seq && !c.stopped
		c.mu.Unlock()

		if !current {
			return
		}

		got := m

		err := n.resolveClaim(n.retCtx, &got)
		if errors.Is(err, errClaimForeign) {
			return
		}

		if err != nil {
			continue
		}

		n.retainedClaimDown.Store(0)

		c.mu.Lock()

		if rev, waiting := c.claimWait[ns]; waiting && rev == m.Seq && !c.stopped {
			delete(c.claimWait, ns)

			pk := retainedPacket(c.tenant, &got, n.maxMessageExpiry())
			c.view[ns] = pk
			setRetained(n.mochi, pk)
			n.retainedApplied.Add(1)
		}

		c.mu.Unlock()

		return
	}
}
