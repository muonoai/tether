package perm_test

import (
	"context"
	"errors"
	"maps"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/warden"
	wid "github.com/xraph/warden/id"
	"github.com/xraph/warden/keysmithbridge"
	"github.com/xraph/warden/role"
	wstore "github.com/xraph/warden/store"
	wmemory "github.com/xraph/warden/store/memory"

	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/perm"
	"github.com/muonoai/tether/scope"
	"github.com/muonoai/tether/tenant"
)

// The broker forgets cached grants through its own interface.
var _ broker.PermCache = (*perm.Loader)(nil)

// countingStore counts the warden store reads a roles load starts with, and
// can hold them at a gate or fail them.
type countingStore struct {
	wstore.Store

	calls   atomic.Int64
	fail    atomic.Bool
	entered chan struct{}

	mu   sync.Mutex
	gate chan struct{}
}

var errStore = errors.New("store down")

func (s *countingStore) ListRolesForSubject(ctx context.Context, tenantID string, ns []string, kind, subjectID string) ([]wid.RoleID, error) {
	s.calls.Add(1)

	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()

	if gate != nil {
		s.entered <- struct{}{}

		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if s.fail.Load() {
		return nil, errStore
	}

	return s.Store.ListRolesForSubject(ctx, tenantID, ns, kind, subjectID)
}

// hold makes every read wait until the returned func is called.
func (s *countingStore) hold() (release func()) {
	g := make(chan struct{})

	s.mu.Lock()
	s.gate = g
	s.mu.Unlock()

	return func() {
		s.mu.Lock()
		s.gate = nil
		s.mu.Unlock()
		close(g)
	}
}

func newCountingEnv(t *testing.T) (*env, *countingStore) {
	t.Helper()

	st := &countingStore{Store: wmemory.New(), entered: make(chan struct{}, 64)}
	rec := &updateRecorder{}

	eng, err := warden.NewEngine(warden.WithStore(st), warden.WithPlugin(rec))
	require.NoError(t, err)

	ten := &tenant.Tenant{ID: id.NewTenantID(), AppID: testApp, ExternalID: testOrg, Enabled: true}

	return &env{eng: eng, rec: rec, ten: ten, ctx: scope.With(t.Context(), testApp, testOrg)}, st
}

// otherTenant is a second tenant in the same warden engine.
type otherTenant struct {
	ten *tenant.Tenant
	ctx context.Context
}

// otherOrg is the external ID of the second tenant.
const otherOrg = "aorg_2"

// otherTenant returns a tenant of the same app with another external ID.
// (Warden scopes roles and assignments by the external ID alone.)
func (*env) otherTenant(t *testing.T) *otherTenant {
	t.Helper()

	return &otherTenant{
		ten: &tenant.Tenant{ID: id.NewTenantID(), AppID: testApp, ExternalID: otherOrg, Enabled: true},
		ctx: scope.With(t.Context(), testApp, otherOrg),
	}
}

// grant creates a role in o holding pub and assigns it to keyID.
func (e *env) grant(t *testing.T, o *otherTenant, slug, keyID string, pub ...string) {
	t.Helper()

	require.NoError(t, e.eng.Store().CreateRole(o.ctx, &role.Role{
		TenantID: o.ten.ExternalID, AppID: o.ten.AppID, Name: slug, Slug: slug, Metadata: tetherMD(pub, nil),
	}))
	require.NoError(t, keysmithbridge.New(e.eng).AssignRoleToAPIKey(o.ctx, o.ten.ExternalID, keyID, slug))
}

// setPublish replaces a role's publish grants in o's store directly, which
// fires no hook: only the cache's TTL or a Forget makes a loader see it.
func (e *env) setPublish(t *testing.T, o *otherTenant, slug string, pub ...string) {
	t.Helper()

	r, err := e.eng.Store().GetRoleBySlug(o.ctx, o.ten.ExternalID, "", slug)
	require.NoError(t, err)

	md := maps.Clone(r.Metadata)
	md[perm.MetadataKey] = map[string]any{"publish": pub}
	r.Metadata = md

	require.NoError(t, e.eng.Store().UpdateRole(o.ctx, r))
}

func (e *env) home() *otherTenant { return &otherTenant{ten: e.ten, ctx: e.ctx} }

func keyIdentity(tn *tenant.Tenant, keyID string) *auth.Identity {
	return &auth.Identity{Tenant: tn, PrincipalKind: auth.PrincipalKindAPIKey, PrincipalID: keyID}
}

func publishOf(t *testing.T, l *perm.Loader, ident *auth.Identity) []string {
	t.Helper()

	rules, _, err := l.Load(t.Context(), ident)
	require.NoError(t, err)

	return rules.Publish
}

// clock is a settable time for the cache.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = c.now.Add(d)
}

func TestLoadHitSkipsTheStoreUntilTTL(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)
	clk := &clock{now: time.Unix(1_000_000, 0)}
	perm.SetCacheClock(l, clk.Now)

	assert.Equal(t, []string{"a"}, publishOf(t, l, e.identity()))
	assert.EqualValues(t, 1, st.calls.Load())

	e.setPublish(t, e.home(), "device", "b")

	clk.advance(59 * time.Second)
	assert.Equal(t, []string{"a"}, publishOf(t, l, e.identity()), "served from the cache")
	assert.EqualValues(t, 1, st.calls.Load())

	clk.advance(time.Second)
	assert.Equal(t, []string{"b"}, publishOf(t, l, e.identity()), "expired at 60 s")
	assert.EqualValues(t, 2, st.calls.Load())
}

func TestLoadReturnsCopies(t *testing.T) {
	t.Parallel()

	e, _ := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)

	rules, roleIDs, err := l.Load(t.Context(), e.identity())
	require.NoError(t, err)

	rules.Publish[0] = "changed"
	roleIDs[0] = "changed"

	rules, roleIDs, err = l.Load(t.Context(), e.identity())
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, rules.Publish)
	assert.Equal(t, []string{e.roleID(t, "device")}, roleIDs)
}

func TestLoadSharesConcurrentMisses(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)
	release := st.hold()

	const callers = 16

	var wg sync.WaitGroup

	got := make([][]string, callers)
	errs := make([]error, callers)

	for i := range callers {
		wg.Go(func() {
			rules, _, err := l.Load(t.Context(), e.identity())
			got[i], errs[i] = rules.Publish, err
		})
	}

	<-st.entered
	require.Eventually(t, func() bool { return perm.CacheWaiters(l) == callers-1 }, 5*time.Second, time.Millisecond)
	release()
	wg.Wait()

	for i := range callers {
		require.NoError(t, errs[i])
		assert.Equal(t, []string{"a"}, got[i])
	}

	assert.EqualValues(t, 1, st.calls.Load(), "one store read for the whole burst")

	assert.Equal(t, []string{"a"}, publishOf(t, l, e.identity()))
	assert.EqualValues(t, 1, st.calls.Load())
}

func TestLoadWaiterRetriesWhenLeaderGivesUp(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)
	release := st.hold()

	leaderCtx, cancel := context.WithCancel(t.Context())
	leaderErr := make(chan error, 1)

	go func() {
		_, _, err := l.Load(leaderCtx, e.identity())
		leaderErr <- err
	}()

	<-st.entered

	follower := make(chan []string, 1)

	go func() {
		rules, _, err := l.Load(t.Context(), e.identity())
		assert.NoError(t, err)
		follower <- rules.Publish
	}()

	require.Eventually(t, func() bool { return perm.CacheWaiters(l) == 1 }, 5*time.Second, time.Millisecond)

	cancel()
	require.ErrorIs(t, <-leaderErr, context.Canceled)

	<-st.entered // the follower's own read
	release()

	assert.Equal(t, []string{"a"}, <-follower)
	assert.EqualValues(t, 2, st.calls.Load())
}

func TestLoadDoesNotCacheErrors(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)

	st.fail.Store(true)

	_, _, err := l.Load(t.Context(), e.identity())
	require.ErrorIs(t, err, errStore)

	st.fail.Store(false)

	assert.Equal(t, []string{"a"}, publishOf(t, l, e.identity()))
	assert.EqualValues(t, 2, st.calls.Load())
}

func TestLoadCacheKeyHasTenantAndKind(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	second := e.otherTenant(t)

	e.grant(t, e.home(), "device", testKey, "home")
	e.grant(t, second, "device", testKey, "other-org")

	e.createRole(t, "viewer", "", tetherMD([]string{"user"}, nil))
	e.assignKind(t, warden.SubjectUser, testKey, "viewer")

	l := perm.NewLoader(e.eng)
	user := &auth.Identity{Tenant: e.ten, PrincipalKind: auth.PrincipalKindUser, PrincipalID: testKey}

	for range 2 {
		assert.Equal(t, []string{"home"}, publishOf(t, l, e.identity()))
		assert.Equal(t, []string{"other-org"}, publishOf(t, l, keyIdentity(second.ten, testKey)))
		assert.Equal(t, []string{"user"}, publishOf(t, l, user))
	}

	assert.EqualValues(t, 3, st.calls.Load(), "one read per tenant and kind, then hits")
	assert.Equal(t, 3, perm.CacheLen(l))
}

func TestForgetPrincipalDropsItEverywhere(t *testing.T) {
	t.Parallel()

	e, _ := newCountingEnv(t)
	other := e.otherTenant(t)

	e.grant(t, e.home(), "device", testKey, "a")
	e.grant(t, other, "device", testKey, "a")
	e.grant(t, e.home(), "bystander", "akey_2", "a")

	l := perm.NewLoader(e.eng)
	bystander := keyIdentity(e.ten, "akey_2")

	for _, ident := range []*auth.Identity{e.identity(), keyIdentity(other.ten, testKey), bystander} {
		assert.Equal(t, []string{"a"}, publishOf(t, l, ident))
	}

	e.setPublish(t, e.home(), "device", "b")
	e.setPublish(t, other, "device", "b")
	e.setPublish(t, e.home(), "bystander", "b")

	l.ForgetPrincipal(testKey)

	assert.Equal(t, []string{"b"}, publishOf(t, l, e.identity()))
	assert.Equal(t, []string{"b"}, publishOf(t, l, keyIdentity(other.ten, testKey)))
	assert.Equal(t, []string{"a"}, publishOf(t, l, bystander), "another principal stays cached")
}

func TestForgetRoleDropsTheRolesTenant(t *testing.T) {
	t.Parallel()

	e, _ := newCountingEnv(t)
	other := e.otherTenant(t)

	e.grant(t, e.home(), "device", testKey, "a")
	e.grant(t, e.home(), "unrelated", "akey_2", "a")
	e.grant(t, other, "device", testKey, "a")

	l := perm.NewLoader(e.eng)
	sameTenant := keyIdentity(e.ten, "akey_2")
	otherTenant := keyIdentity(other.ten, testKey)

	for _, ident := range []*auth.Identity{e.identity(), sameTenant, otherTenant} {
		assert.Equal(t, []string{"a"}, publishOf(t, l, ident))
	}

	e.setPublish(t, e.home(), "device", "b")
	e.setPublish(t, e.home(), "unrelated", "b")
	e.setPublish(t, other, "device", "b")

	l.ForgetRole(e.roleID(t, "device"))

	assert.Equal(t, []string{"b"}, publishOf(t, l, e.identity()))
	assert.Equal(t, []string{"b"}, publishOf(t, l, sameTenant),
		"the whole tenant goes: a renamed role can become another role's parent")
	assert.Equal(t, []string{"a"}, publishOf(t, l, otherTenant), "another tenant stays cached")
}

func TestForgetUnknownRoleDropsEverything(t *testing.T) {
	t.Parallel()

	e, _ := newCountingEnv(t)
	other := e.otherTenant(t)

	// child names a parent that does not exist yet.
	e.createRole(t, "child", "base", tetherMD([]string{"child"}, nil))
	e.assign(t, "child")
	e.grant(t, other, "device", testKey, "a")

	l := perm.NewLoader(e.eng)

	assert.Equal(t, []string{"child"}, publishOf(t, l, e.identity()))
	assert.Equal(t, []string{"a"}, publishOf(t, l, keyIdentity(other.ten, testKey)))

	e.createRole(t, "base", "", tetherMD([]string{"base"}, nil))
	assert.Equal(t, []string{"child"}, publishOf(t, l, e.identity()), "cached")

	l.ForgetRole(e.roleID(t, "base"))
	assert.Equal(t, 0, perm.CacheLen(l))
	assert.ElementsMatch(t, []string{"child", "base"}, publishOf(t, l, e.identity()))
}

func TestForgetDuringLoadIsNotCached(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)
	e.grant(t, e.home(), "device", testKey, "a")

	l := perm.NewLoader(e.eng)
	release := st.hold()

	first := make(chan error, 1)

	go func() {
		_, _, err := l.Load(t.Context(), e.identity())
		first <- err
	}()

	<-st.entered

	l.ForgetPrincipal(testKey)

	// A caller after the Forget does not join the load that began before it.
	second := make(chan error, 1)

	go func() {
		_, _, err := l.Load(t.Context(), e.identity())
		second <- err
	}()

	<-st.entered
	assert.EqualValues(t, 2, st.calls.Load())

	release()
	require.NoError(t, <-first)
	require.NoError(t, <-second)

	// Only the second load, which began after the Forget, was stored.
	assert.Equal(t, 1, perm.CacheLen(l))
	assert.Equal(t, []string{"a"}, publishOf(t, l, e.identity()))
	assert.EqualValues(t, 2, st.calls.Load())
}

func TestCacheIsBounded(t *testing.T) {
	t.Parallel()

	e, st := newCountingEnv(t)

	l := perm.NewLoader(e.eng)
	perm.SetCacheLimits(l, time.Minute, 2)

	for _, k := range []string{"akey_1", "akey_2", "akey_3"} {
		publishOf(t, l, keyIdentity(e.ten, k))
	}

	assert.Equal(t, 2, perm.CacheLen(l))
	assert.EqualValues(t, 3, st.calls.Load())

	publishOf(t, l, keyIdentity(e.ten, "akey_3"))
	assert.EqualValues(t, 3, st.calls.Load(), "the newest stays")

	publishOf(t, l, keyIdentity(e.ten, "akey_1"))
	assert.EqualValues(t, 4, st.calls.Load(), "the oldest went first")
	assert.Equal(t, 2, perm.CacheLen(l))
}
