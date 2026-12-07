package tenantcfg

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
)

// fakeSource is a Source over maps, keyed by external ID. app holds the
// app-wide config values a tenant without its own reads.
type fakeSource struct {
	mu      sync.Mutex
	config  map[string]map[string]string
	app     map[string]string
	secrets map[string]map[string]string
	err     error
	reads   atomic.Int64
	// gate, when set, blocks every read until it is closed.
	gate chan struct{}
}

func newFake() *fakeSource {
	return &fakeSource{
		config:  map[string]map[string]string{},
		app:     map[string]string{},
		secrets: map[string]map[string]string{},
	}
}

// setLimits sets the tenant's own KeyLimits value.
func (f *fakeSource) setLimits(ext, v string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.config[ext] == nil {
		f.config[ext] = map[string]string{}
	}

	f.config[ext][KeyLimits] = v
}

func (f *fakeSource) setSecret(ext, name, v string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.secrets[ext] == nil {
		f.secrets[ext] = map[string]string{}
	}

	f.secrets[ext][name] = v
}

func (f *fakeSource) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.err = err
}

func (f *fakeSource) wait(ctx context.Context) error {
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()

	if gate == nil {
		return nil
	}

	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *fakeSource) Config(ctx context.Context, t Tenant, key string) ([]byte, error) {
	f.reads.Add(1)

	if err := f.wait(ctx); err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return nil, f.err
	}

	if v, ok := f.config[t.ExternalID][key]; ok {
		return []byte(v), nil
	}

	if v, ok := f.app[key]; ok {
		return []byte(v), nil
	}

	return nil, fmt.Errorf("fake: %w", tether.ErrNotFound)
}

func (f *fakeSource) Secret(ctx context.Context, t Tenant, name string) ([]byte, error) {
	f.reads.Add(1)

	if err := f.wait(ctx); err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	if f.err != nil {
		return nil, f.err
	}

	if v, ok := f.secrets[t.ExternalID][name]; ok {
		return []byte(v), nil
	}

	return nil, fmt.Errorf("fake: %w", tether.ErrNotFound)
}

// clock is a settable clock for the cache.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func newClock() *clock { return &clock{t: time.Unix(1_700_000_000, 0)} }

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.t = c.t.Add(d)
}

var (
	acme   = Tenant{ID: "ttnt_acme", AppID: "app", ExternalID: "acme"}
	globex = Tenant{ID: "ttnt_globex", AppID: "app", ExternalID: "globex"}
)

func newTestCache(t *testing.T, src Source, opts ...CacheOption) (*Cache, *clock) {
	t.Helper()

	clk := newClock()
	c := NewCache(src, Config{CacheTTL: 30 * time.Second, RetryAfter: 5 * time.Second, Timeout: time.Second},
		append([]CacheOption{withClock(clk.now)}, opts...)...)
	t.Cleanup(c.Close)

	return c, clk
}

// settle waits until no read runs in the cache.
func settle(t *testing.T, c *Cache) {
	t.Helper()

	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()

		for _, e := range c.entries {
			if e.inflight != nil {
				return false
			}
		}

		return true
	}, 2*time.Second, time.Millisecond)
}

func TestCacheReads(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"max_connections": 5}`)
	src.setSecret("acme", "tether.s3", "key-a")

	c, _ := newTestCache(t, src)
	ctx := t.Context()

	b, err := c.Config(ctx, acme, KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_connections": 5}`, string(b))

	o, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	require.NotNil(t, o.MaxConnections)
	assert.Equal(t, 5, *o.MaxConnections)

	s, err := c.Secret(ctx, acme, "tether.s3")
	require.NoError(t, err)
	assert.Equal(t, "key-a", string(s))

	_, err = c.Secret(ctx, acme, "tether.other")
	require.ErrorIs(t, err, tether.ErrNotFound)

	_, err = c.Config(ctx, acme, "tether.other")
	require.ErrorIs(t, err, tether.ErrNotFound)

	// No overrides is the zero override, not an error.
	o, err = c.Limits(ctx, globex)
	require.NoError(t, err)
	assert.True(t, o.IsZero())
}

func TestCacheServesFromMemory(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)

	c, clk := newTestCache(t, src)
	ctx := t.Context()

	for range 5 {
		_, err := c.Limits(ctx, acme)
		require.NoError(t, err)
	}

	assert.Equal(t, int64(1), src.reads.Load(), "one read, then memory")

	// A caller may change what it got without touching the cache.
	b, err := c.Config(ctx, acme, KeyLimits)
	require.NoError(t, err)
	b[0] = 'X'

	b, err = c.Config(ctx, acme, KeyLimits)
	require.NoError(t, err)
	assert.JSONEq(t, `{"burst": 2}`, string(b))

	// Past the TTL the old answer is served at once and a read runs in the
	// background.
	src.setLimits("acme", `{"burst": 3}`)
	clk.add(31 * time.Second)

	o, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 2, *o.Burst, "stale answer while the read runs")

	settle(t, c)

	o, err = c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 3, *o.Burst)
	assert.Equal(t, int64(2), src.reads.Load())
}

func TestCacheColdReadsShareOneRead(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)
	src.gate = make(chan struct{})

	c, _ := newTestCache(t, src)

	var wg sync.WaitGroup

	errs := make(chan error, 50)

	for range 50 {
		wg.Go(func() {
			_, err := c.Limits(t.Context(), acme)
			errs <- err
		})
	}

	require.Eventually(t, func() bool { return src.reads.Load() == 1 }, time.Second, time.Millisecond)
	close(src.gate)
	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	assert.Equal(t, int64(1), src.reads.Load(), "a connect storm makes one read")
}

func TestCacheOutage(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)

	c, clk := newTestCache(t, src)
	ctx := t.Context()

	_, err := c.Limits(ctx, acme)
	require.NoError(t, err)

	boom := errors.New("vault down")
	src.fail(boom)
	clk.add(31 * time.Second)

	// The last answer is served through the outage.
	for range 3 {
		o, lerr := c.Limits(ctx, acme)
		require.NoError(t, lerr)
		assert.Equal(t, 2, *o.Burst)
		settle(t, c)
	}

	assert.Equal(t, int64(2), src.reads.Load(), "a failure is not retried before RetryAfter")

	// An evicted value waits for its read, and when that fails gets the
	// answer held.
	c.Evict(acme.ID)

	o, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 2, *o.Burst)
	assert.Equal(t, int64(3), src.reads.Load())

	// A value never read returns the failure, and remembers it.
	_, err = c.Limits(ctx, globex)
	require.ErrorIs(t, err, boom)

	_, err = c.Limits(ctx, globex)
	require.ErrorIs(t, err, boom)
	assert.Equal(t, int64(4), src.reads.Load())

	// After RetryAfter it is read again.
	src.fail(nil)
	clk.add(6 * time.Second)

	o, err = c.Limits(ctx, globex)
	require.NoError(t, err)
	assert.True(t, o.IsZero())
}

func TestCacheRefusesInvalidLimits(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)

	c, clk := newTestCache(t, src)
	ctx := t.Context()

	_, err := c.Limits(ctx, acme)
	require.NoError(t, err)

	for _, bad := range []string{`{"burst": -1}`, `{"burts": 3}`, `not json`, `{"max_session_expiry": "10ms"}`} {
		src.setLimits("acme", bad)
		clk.add(31 * time.Second)

		_, err = c.Limits(ctx, acme)
		require.NoError(t, err)
		settle(t, c)

		o, lerr := c.Limits(ctx, acme)
		require.NoError(t, lerr, bad)
		assert.Equal(t, 2, *o.Burst, "a bad edit keeps the last good value: %s", bad)
	}

	// Never read, an invalid value is an invalid input error.
	src.setLimits("globex", `{"burst": -1}`)

	_, err = c.Limits(ctx, globex)
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

func TestCacheEvictAndOnChange(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)

	type change struct {
		tenant string
		kind   Kind
		name   string
	}

	changes := make(chan change, 10)
	c, _ := newTestCache(t, src, WithOnChange(func(t Tenant, kind Kind, name string) {
		changes <- change{t.ID, kind, name}
	}))
	ctx := t.Context()

	_, err := c.Limits(ctx, acme)
	require.NoError(t, err)

	// An evicted value is read again on the next call, within the TTL.
	src.setLimits("acme", `{"burst": 4}`)
	c.Evict(acme.ID)

	_, err = c.Limits(ctx, acme)
	require.NoError(t, err)
	settle(t, c)

	o, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 4, *o.Burst)

	select {
	case ch := <-changes:
		assert.Equal(t, change{acme.ID, KindConfig, KeyLimits}, ch)
	case <-time.After(time.Second):
		t.Fatal("no change reported")
	}

	// Fresh reads past the cache, keeps the answer, and reports nothing.
	src.setLimits("acme", `{"burst": 6}`)

	o, err = c.FreshLimits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 6, *o.Burst)

	o, err = c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 6, *o.Burst)

	// Removing the value is a change too.
	src.mu.Lock()
	delete(src.config["acme"], KeyLimits)
	src.mu.Unlock()
	c.Evict(acme.ID)

	_, err = c.Limits(ctx, acme)
	require.NoError(t, err)
	settle(t, c)

	select {
	case ch := <-changes:
		assert.Equal(t, change{acme.ID, KindConfig, KeyLimits}, ch)
	case <-time.After(time.Second):
		t.Fatal("no change reported for a removed value")
	}

	assert.Empty(t, changes)
}

func TestCacheRefreshLiveTenants(t *testing.T) {
	src := newFake()
	src.setLimits("acme", `{"burst": 2}`)
	src.setLimits("globex", `{"burst": 2}`)

	changed := make(chan string, 10)
	c, clk := newTestCache(t, src, WithOnChange(func(t Tenant, _ Kind, _ string) { changed <- t.ID }))
	ctx := t.Context()

	_, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	_, err = c.Limits(ctx, globex)
	require.NoError(t, err)

	src.setLimits("acme", `{"burst": 3}`)
	src.setLimits("globex", `{"burst": 3}`)
	clk.add(31 * time.Second)

	// Only the live tenant is read again, with no caller asking.
	c.Refresh([]string{acme.ID})
	settle(t, c)

	select {
	case id := <-changed:
		assert.Equal(t, acme.ID, id)
	case <-time.After(time.Second):
		t.Fatal("refresh found no change")
	}

	assert.Equal(t, int64(3), src.reads.Load())

	// An entry no caller read for ten TTLs, of a tenant not live, goes.
	clk.add(301 * time.Second)
	c.Refresh([]string{acme.ID})
	settle(t, c)

	c.mu.Lock()
	_, kept := c.entries[entryKey{acme.ID, KindConfig, KeyLimits}]
	_, pruned := c.entries[entryKey{globex.ID, KindConfig, KeyLimits}]
	c.mu.Unlock()

	assert.True(t, kept)
	assert.False(t, pruned)
}

func TestCacheTenantIsolation(t *testing.T) {
	src := newFake()
	src.app[KeyLimits] = `{"max_connections": 100}`
	src.setLimits("acme", `{"max_connections": 5}`)
	src.setSecret("acme", "tether.s3", "acme-key")

	c, _ := newTestCache(t, src)
	ctx := t.Context()

	o, err := c.Limits(ctx, acme)
	require.NoError(t, err)
	assert.Equal(t, 5, *o.MaxConnections)

	// globex has no override of its own and reads the app's, never acme's.
	o, err = c.Limits(ctx, globex)
	require.NoError(t, err)
	assert.Equal(t, 100, *o.MaxConnections)

	// A secret is the tenant's own: globex cannot see acme's.
	s, err := c.Secret(ctx, acme, "tether.s3")
	require.NoError(t, err)
	assert.Equal(t, "acme-key", string(s))

	_, err = c.Secret(ctx, globex, "tether.s3")
	require.ErrorIs(t, err, tether.ErrNotFound)

	// Two tenants sharing an external ID cannot happen, but the cache keys
	// by Tether ID anyway: evicting one leaves the other.
	c.Evict(globex.ID)

	c.mu.Lock()
	stale := c.entries[entryKey{acme.ID, KindSecret, "tether.s3"}].stale
	c.mu.Unlock()
	assert.False(t, stale)

	// A tenant without a Tether ID or an external ID is never asked about:
	// a store reads an empty tenant as the app.
	for _, bad := range []Tenant{{ID: "ttnt_x", AppID: "app"}, {AppID: "app", ExternalID: "acme"}} {
		_, err = c.Secret(ctx, bad, "tether.s3")
		require.ErrorIs(t, err, tether.ErrInvalidInput)

		_, err = c.FreshLimits(ctx, bad)
		require.ErrorIs(t, err, tether.ErrInvalidInput)
	}
}

func TestCacheClose(t *testing.T) {
	src := newFake()
	src.gate = make(chan struct{})

	c, _ := newTestCache(t, src)

	done := make(chan error, 1)

	go func() {
		_, err := c.Limits(context.Background(), acme)
		done <- err
	}()

	require.Eventually(t, func() bool { return src.reads.Load() == 1 }, time.Second, time.Millisecond)
	c.Close()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(time.Second):
		t.Fatal("a read waiting on a closed cache did not return")
	}
}
