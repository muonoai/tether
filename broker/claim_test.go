package broker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/tenant"
)

// claimTestThreshold is the claim threshold of the test cells: small, so a
// claim-checked payload is quick to send.
const claimTestThreshold = 1024

// memClaims is a ClaimStore in memory, shared by every node of a test cell.
type memClaims struct {
	mu   sync.Mutex
	objs map[string]memClaim
}

type memClaim struct {
	data     []byte
	tenant   string
	modified time.Time
}

func newMemClaims() *memClaims { return &memClaims{objs: make(map[string]memClaim)} }

func (s *memClaims) Put(_ context.Context, tenantID, key string, payload []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.objs[key] = memClaim{data: slices.Clone(payload), tenant: tenantID, modified: time.Now()}

	return nil
}

func (s *memClaims) Get(_ context.Context, tenantID, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	o, ok := s.objs[key]
	if !ok {
		return nil, fmt.Errorf("no object %s: %w", key, tether.ErrNotFound)
	}

	if o.tenant != tenantID {
		return nil, fmt.Errorf("object %s is not %s's", key, tenantID)
	}

	return slices.Clone(o.data), nil
}

func (s *memClaims) Delete(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.objs, key)

	return nil
}

func (s *memClaims) List(_ context.Context, prefix string, fn func(ClaimObject) error) error {
	for _, k := range s.keys(prefix) {
		s.mu.Lock()
		o, ok := s.objs[k]
		s.mu.Unlock()

		if !ok {
			continue
		}

		if err := fn(ClaimObject{Key: k, Modified: o.modified}); err != nil {
			return err
		}
	}

	return nil
}

func (s *memClaims) Dirs(_ context.Context, prefix string) ([]string, error) {
	seen := map[string]struct{}{}

	for _, k := range s.keys(prefix) {
		if i := strings.Index(k[len(prefix):], "/"); i >= 0 {
			seen[k[:len(prefix)+i+1]] = struct{}{}
		}
	}

	out := make([]string, 0, len(seen))
	for d := range seen {
		out = append(out, d)
	}

	sort.Strings(out)

	return out, nil
}

// keys lists the keys under prefix, sorted.
func (s *memClaims) keys(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []string

	for k := range s.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}

	sort.Strings(out)

	return out
}

// nodeClaims is one node's view of a shared memClaims, with switches that
// make its own reads or writes fail and a count of its reads.
type nodeClaims struct {
	*memClaims

	failGet, failPut atomic.Bool
	gets             atomic.Int64
}

var errStoreDown = errors.New("claim store down (test)")

func (s *nodeClaims) Put(ctx context.Context, tenantID, key string, payload []byte) error {
	if s.failPut.Load() {
		return errStoreDown
	}

	return s.memClaims.Put(ctx, tenantID, key, payload)
}

func (s *nodeClaims) Get(ctx context.Context, tenantID, key string) ([]byte, error) {
	s.gets.Add(1)

	if s.failGet.Load() {
		return nil, errStoreDown
	}

	return s.memClaims.Get(ctx, tenantID, key)
}

// claimCell is a test cell with the claim-check on every node, all over one
// memClaims; t2 gets limits of its own.
type claimCell struct {
	*testCell

	store *memClaims
	views []*nodeClaims
	// clock is added to the real time on every node (claimNode.now).
	clock atomic.Int64
}

func startClaimCell(t *testing.T, nodes int, t2Limits tenant.Limits) *claimCell {
	t.Helper()

	cc := &claimCell{store: newMemClaims()}

	t1, t2 := newTenant(tenant.Limits{}), newTenant(t2Limits)
	all := acl.Rules{Publish: []string{"#"}, Subscribe: []string{"#"}}

	c := startClusterWith(t, nodes, testConfig(),
		map[string]*auth.Identity{"u1": ident(t1, "u1"), "u2": ident(t2, "u2")},
		fakePerms{rules: map[string]acl.Rules{"u1": all, "u2": all}},
		func(b *Broker) {
			view := &nodeClaims{memClaims: cc.store}
			cc.views = append(cc.views, view)

			require.NoError(t, b.cluster.initClaims(&Claims{Store: view, Threshold: claimTestThreshold, SweepInterval: -1}))
			b.cluster.now = func() time.Time { return time.Now().Add(time.Duration(cc.clock.Load())) }
		})
	c.t1, c.t2 = t1, t2
	cc.testCell = c

	return cc
}

// bigPayload is a payload of n bytes over the threshold, distinct per tag.
func bigPayload(tag string, n int) string {
	return tag + ":" + strings.Repeat(tag[:1], n)
}

// logEntries reads every log entry of tenantID up to its reader's position
// on b, as stored: claim-checked ones without their payload.
func logEntries(t *testing.T, b *Broker, tenantID string) []cluster.LogMessage {
	t.Helper()

	var last uint64

	eventually(t, "the tenant's reader to have a position", func() bool {
		tt := b.cluster.trackIfAny(tenantID)
		if tt == nil {
			return false
		}

		last = tt.livePos.Load()

		return last > 0
	})

	var out []cluster.LogMessage

	for seq := uint64(1); seq <= last; seq++ {
		m, err := b.cluster.Log.Get(t.Context(), tenantID, seq)
		if errors.Is(err, tether.ErrNotFound) {
			continue
		}

		require.NoError(t, err)

		out = append(out, m)
	}

	return out
}

// A QoS 1 and a QoS 2 message over the threshold published on A reach a
// subscriber on B and one on A with their bytes; the log holds a claim and no
// payload for them, under the tenant's key, and a small message whole. A
// host publish over the threshold is claim-checked too.
func TestClaimCheckAcrossNodes(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{})
	tid := c.t1.ID.String()

	remote, _, err := connect5(t, c.addr(1), "remote", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, remote, "big/#", 2, false)

	local, _, err := connect5(t, c.addr(0), "local", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, local, "big/#", 2, false)

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	one, two, host := bigPayload("one", 4096), bigPayload("two", 8192), bigPayload("host", 2048)

	require.Equal(t, byte(0), publishQ(t, pub, "big/1", one, 1))
	require.Equal(t, byte(0), publishQ(t, pub, "big/2", two, 2))
	require.NoError(t, c.nodes[0].Publish(t.Context(), tid, "big/h", []byte(host), 1, false))
	require.Equal(t, byte(0), publishQ(t, pub, "big/end", "end", 1))

	for _, s := range []*client5{remote, local} {
		require.Equal(t, map[string]int{one: 1, two: 1, host: 1}, drainToEnd(t, s))
		noMoreMsgs(t, s)
	}

	keys := c.store.keys(claimLogPrefix)
	require.Len(t, keys, 3)

	for _, k := range keys {
		owner, ok := claimTenant(k)
		require.True(t, ok, k)
		require.Equal(t, tid, owner)
	}

	var claimed, whole int

	for _, m := range logEntries(t, c.nodes[1], tid) {
		if m.Claim.IsZero() {
			whole++

			require.Equal(t, "end", string(m.Payload))

			continue
		}

		claimed++

		require.Empty(t, m.Payload)
		require.Contains(t, keys, m.Claim.Key)
	}

	require.Equal(t, 3, claimed)
	require.Equal(t, 1, whole)

	// A had every payload from its own writes; B fetched each once for its
	// subscriber.
	require.Zero(t, c.views[0].gets.Load())
	require.Equal(t, int64(3), c.views[1].gets.Load())
}

// A cell of one node: the publisher's node is the subscriber's.
func TestClaimCheckSingleNode(t *testing.T) {
	c := startClaimCell(t, 1, tenant.Limits{})

	sub, _, err := connect5(t, c.addr(0), "sub", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, sub, "big/#", 1, false)

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	payload := bigPayload("solo", 5000)

	require.Equal(t, byte(0), publishQ(t, pub, "big/x", payload, 1))
	require.Equal(t, byte(0), publishQ(t, pub, "big/end", "end", 1))

	require.Equal(t, map[string]int{payload: 1}, drainToEnd(t, sub))
	require.Len(t, c.store.keys(claimLogPrefix), 1)
}

// A fetch that fails at delivery acks nothing: the persistent session on B
// gets neither the claim-checked message nor the one after it while B cannot
// fetch, and both, in order and once each, when it can again.
func TestClaimCheckFetchFailureRetried(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{})

	sub, _, err := connect5(t, c.addr(1), "sub", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, sub, "big/#", 1, false)

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	c.views[1].failGet.Store(true)

	payload := bigPayload("retry", 3000)

	require.Equal(t, byte(0), publishQ(t, pub, "big/x", payload, 1))
	require.Equal(t, byte(0), publishQ(t, pub, "big/x", "after", 1))

	eventually(t, "B to fail a fetch", func() bool { return c.nodes[1].cluster.claimFetchErrors.Load() > 0 })
	noMoreMsgs(t, sub)

	c.views[1].failGet.Store(false)

	first := recvLog(t, sub)
	require.Equal(t, "big/x", first.Topic)
	require.Equal(t, payload, first.Payload)
	require.Equal(t, "after", recvLog(t, sub).Payload)
	noMoreMsgs(t, sub)
}

// A failed put is retried like a failed append, and the PUBACK waits for it.
func TestClaimCheckPutFailureRetried(t *testing.T) {
	c := startClaimCell(t, 1, tenant.Limits{})

	sub, _, err := connect5(t, c.addr(0), "sub", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, sub, "big/#", 1, false)

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	c.views[0].failPut.Store(true)

	acked := make(chan byte, 1)
	payload := bigPayload("put", 2000)

	go func() { acked <- publishQ(t, pub, "big/x", payload, 1) }()

	select {
	case <-acked:
		t.Fatal("PUBACK before the payload was stored")
	case <-time.After(settle):
	}

	c.views[0].failPut.Store(false)

	require.Equal(t, byte(0), <-acked)
	require.Equal(t, payload, recvLog(t, sub).Payload)
}

// An offline persistent session gets a claim-checked message when it comes
// back, on the node that never fetched it, from its replay.
func TestClaimCheckReplayAfterReconnect(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{})

	sub, _, err := connect5(t, c.addr(1), "sub", "u1", false)
	require.NoError(t, err)
	subscribeQoS(t, sub, "big/#", 1, false)
	require.NoError(t, sub.Disconnect(&paho.Disconnect{ReasonCode: 0}))

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	payload := bigPayload("away", 4000)
	require.Equal(t, byte(0), publishQ(t, pub, "big/x", payload, 1))

	gets := c.views[1].gets.Load()

	back, ca, err := connect5(t, c.addr(1), "sub", "u1", false)
	require.NoError(t, err)
	require.True(t, ca.SessionPresent)

	m := recvLog(t, back)
	require.Equal(t, payload, m.Payload)
	require.Greater(t, c.views[1].gets.Load(), gets)
}

// A retained message over the threshold is kept in the claim store, and the
// retained bucket holds its claim; a SUBSCRIBE on the other node gets its
// bytes. A watch on a warm node that cannot fetch the new payload drops the
// old one and fetches the new in the background.
func TestClaimCheckRetained(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{})
	tid := c.t1.ID.String()

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	v1 := bigPayload("vone", 3000)
	publishRetained5(t, pub, "ret/x", v1)

	ctx, cancel := context.WithTimeout(t.Context(), logWait)
	defer cancel()

	msgs, err := c.nodes[0].cluster.Retained.Load(ctx, tid)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Empty(t, msgs[0].Payload)
	require.True(t, strings.HasPrefix(msgs[0].Claim.Key, claimRetPrefix+tid+"/"), msgs[0].Claim.Key)
	require.Len(t, c.store.keys(claimRetPrefix), 1)

	sub, _, err := connect5(t, c.addr(1), "sub", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, sub, "ret/#", 1, false)

	m := recvLog(t, sub)
	require.Equal(t, "ret/x", m.Topic)
	require.Equal(t, v1, m.Payload)
	require.Equal(t, []RetainedInfo{{Topic: "ret/x", Size: len(v1), QoS: 1}}, c.nodes[1].Retained(tid, "ret/#"))

	// B is warm now. It cannot fetch v2 when its watch reports it.
	c.views[1].failGet.Store(true)

	v2 := bigPayload("vtwo", 3000)
	publishRetained5(t, pub, "ret/x", v2)

	eventually(t, "B to fail the fetch and drop v1", func() bool {
		got, ok := inMochi(c.nodes[1], tid, "ret/x")

		return c.nodes[1].cluster.claimFetchErrors.Load() > 0 && (!ok || got == "")
	})

	c.views[1].failGet.Store(false)

	eventually(t, "B to fetch v2 in the background", func() bool {
		got, _ := inMochi(c.nodes[1], tid, "ret/x")

		return got == v2
	})

	late, _, err := connect5(t, c.addr(1), "late", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, late, "ret/#", 1, false)
	require.Equal(t, v2, recvLog(t, late).Payload)
}

// Shared subscriptions: each claim-checked message reaches one member, with
// its bytes. B cannot fetch at all, so what B's member is offered goes back
// to the group and ends up with A's.
func TestClaimCheckShared(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{})

	ma, _, err := connect5(t, c.addr(0), "ma", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, ma, "$share/g/big/#", 1, false)

	mb, _, err := connect5(t, c.addr(1), "mb", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, mb, "$share/g/big/#", 1, false)

	c.views[1].failGet.Store(true)

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	want := map[string]int{}

	for i := range 10 {
		p := bigPayload(fmt.Sprintf("s%d", i), 1500)
		want[p] = 1

		require.Equal(t, byte(0), publishQ(t, pub, fmt.Sprintf("big/%d", i), p, 1))
	}

	got := map[string]int{}
	for range 10 {
		got[recvLog(t, ma).Payload]++
	}

	require.Equal(t, want, got)
	noMoreMsgs(t, ma)
	noMoreMsgs(t, mb)
}

// Tenant isolation: a tenant's threshold is its own; a claim naming another
// tenant's object is never fetched, so a log entry of t2 that names t1's
// object reaches nobody.
func TestClaimCheckTenantIsolation(t *testing.T) {
	c := startClaimCell(t, 2, tenant.Limits{ClaimThreshold: 1 << 20})
	t1, t2 := c.t1.ID.String(), c.t2.ID.String()

	s1, _, err := connect5(t, c.addr(1), "s1", "u1", true)
	require.NoError(t, err)
	subscribeQoS(t, s1, "big/#", 1, false)

	s2, _, err := connect5(t, c.addr(1), "s2", "u2", true)
	require.NoError(t, err)
	subscribeQoS(t, s2, "big/#", 1, false)

	p1, _, err := connect5(t, c.addr(0), "p1", "u1", true)
	require.NoError(t, err)

	p2, _, err := connect5(t, c.addr(0), "p2", "u2", true)
	require.NoError(t, err)

	mine := bigPayload("mine", 4000)
	require.Equal(t, byte(0), publishQ(t, p1, "big/x", mine, 1))
	require.Equal(t, mine, recvLog(t, s1).Payload)

	// t2's threshold is 1 MiB: its 4000 bytes travel whole.
	theirs := bigPayload("theirs", 4000)
	require.Equal(t, byte(0), publishQ(t, p2, "big/x", theirs, 1))
	require.Equal(t, theirs, recvLog(t, s2).Payload)

	keys := c.store.keys(claimLogPrefix)
	require.Len(t, keys, 1)

	owner, _ := claimTenant(keys[0])
	require.Equal(t, t1, owner)

	// An entry in t2's log naming t1's object.
	stolen := newClaim(keys[0], []byte(mine))
	_, _, err = c.nodes[0].cluster.Log.Append(t.Context(), cluster.LogMessage{
		Tenant: t2, Topic: "big/stolen", QoS: 1, Claim: stolen,
	}, "")
	require.NoError(t, err)

	gets := c.views[1].gets.Load()

	require.Equal(t, byte(0), publishQ(t, p2, "big/end", "end", 1))
	require.Equal(t, "end", recvLog(t, s2).Payload)
	noMoreMsgs(t, s2)
	noMoreMsgs(t, s1)
	require.Equal(t, gets, c.views[1].gets.Load(), "a foreign claim was fetched")

	_, err = c.nodes[1].cluster.fetchClaim(t.Context(), t2, stolen)
	require.ErrorIs(t, err, errClaimForeign)
}

// The sweeper deletes a log payload once the log has dropped its entry, and
// a retained payload once no retained message names it, not before.
func TestClaimSweep(t *testing.T) {
	c := startClaimCell(t, 1, tenant.Limits{})
	n := c.nodes[0].cluster
	tid := c.t1.ID.String()

	pub, _, err := connect5(t, c.addr(0), "pub", "u1", true)
	require.NoError(t, err)

	require.Equal(t, byte(0), publishQ(t, pub, "big/x", bigPayload("log", 2000), 1))
	publishRetained5(t, pub, "ret/x", bigPayload("rone", 2000))
	publishRetained5(t, pub, "ret/x", bigPayload("rtwo", 2000))
	publishRetained5(t, pub, "ret/y", bigPayload("rkeep", 2000))

	eventually(t, "three retained objects", func() bool { return len(c.store.keys(claimRetPrefix)) == 3 })

	retained := func() map[string]string {
		ctx, cancel := context.WithTimeout(t.Context(), logWait)
		defer cancel()

		msgs, err := n.Retained.Load(ctx, tid)
		require.NoError(t, err)

		out := map[string]string{}
		for _, m := range msgs {
			out[m.Topic] = m.Claim.Key
		}

		return out
	}

	eventually(t, "both topics retained", func() bool { return len(retained()) == 2 })

	// The QoS 1 publish and the three retained ones (QoS 1 too) are in
	// the log. Nothing is old enough yet.
	n.sweepClaims(t.Context())
	require.Len(t, c.store.keys(claimLogPrefix), 4)
	require.Len(t, c.store.keys(claimRetPrefix), 3)

	// Past the retained grace: the replaced v1 goes, the named ones stay.
	c.clock.Store(int64(defaultRetainedGrace + time.Minute))
	n.sweepClaims(t.Context())

	named := retained()
	require.ElementsMatch(t, []string{named["ret/x"], named["ret/y"]}, c.store.keys(claimRetPrefix))
	require.Len(t, c.store.keys(claimLogPrefix), 4)

	// ret/x cleared: its payload goes at the next sweep.
	publishRetained5(t, pub, "ret/x", "")
	eventually(t, "ret/x cleared", func() bool { _, ok := retained()["ret/x"]; return !ok })

	n.sweepClaims(t.Context())
	require.Equal(t, []string{named["ret/y"]}, c.store.keys(claimRetPrefix))

	// Past the log's age and the margin: the log payload goes.
	c.clock.Store(int64(n.Config.LogAge() + claimLogMargin + 2*time.Hour))
	n.sweepClaims(t.Context())
	require.Empty(t, c.store.keys(claimLogPrefix))
	require.Equal(t, []string{named["ret/y"]}, c.store.keys(claimRetPrefix))
}
