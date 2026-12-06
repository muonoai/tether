package perm

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/xraph/warden"

	"github.com/muonoai/tether/acl"
)

// Cache defaults. The TTL matches the keysmith validation cache, the other
// CONNECT lookup that warden and keysmith events evict. The size covers the
// design's reconnect storm, 100k clients in 60 s, with one entry each.
const (
	defaultCacheTTL  = 60 * time.Second
	defaultCacheSize = 100_000
)

// errLoadAborted is what a load that never finished (its warden call
// panicked) leaves for the callers waiting on it.
var errLoadAborted = errors.New("tether/perm: roles load did not finish")

// tenantKey is a tenant as warden scopes it.
type tenantKey struct {
	appID, externalID string
}

// cacheKey is everything a load depends on: the tenant, the subject kind and
// the principal.
type cacheKey struct {
	tenantKey

	kind        warden.SubjectKind
	principalID string
}

// cached is one stored load.
type cached struct {
	key     cacheKey
	rules   acl.Rules
	roleIDs []string
	until   time.Time
	elem    *list.Element
}

// flight is a load in progress. Callers that miss on the same key wait for it
// instead of starting their own.
type flight struct {
	done    chan struct{}
	rules   acl.Rules
	roleIDs []string
	err     error

	// stale is set, under the cache's lock, when a Forget covered this key
	// while the load ran: its result is still handed to the callers that
	// waited, but it is not stored, and later callers start a new load.
	stale bool

	// waiters counts the callers that joined, for tests.
	waiters int
}

// cache holds what Loader.Load returned, per (tenant, subject kind,
// principal), for ttl, and at most size entries. Entries are kept in the
// order they were stored, which is also the order they expire in, so the
// oldest goes first when the cache is full.
type cache struct {
	ttl  time.Duration
	size int
	now  func() time.Time

	mu          sync.Mutex
	entries     map[cacheKey]*cached
	order       *list.List // of *cached, oldest first
	byPrincipal map[string]map[cacheKey]struct{}
	byTenant    map[tenantKey]map[cacheKey]struct{}
	flights     map[cacheKey]*flight
}

func newCache() *cache {
	return &cache{
		ttl:         defaultCacheTTL,
		size:        defaultCacheSize,
		now:         time.Now,
		entries:     make(map[cacheKey]*cached),
		order:       list.New(),
		byPrincipal: make(map[string]map[cacheKey]struct{}),
		byTenant:    make(map[tenantKey]map[cacheKey]struct{}),
		flights:     make(map[cacheKey]*flight),
	}
}

func (c *cache) enabled() bool { return c.ttl > 0 && c.size > 0 }

// load returns the cached result for k, waits for a load of k already in
// progress, or runs fn as the load of k and stores what it returns. A
// caller whose wait outlives its own ctx gets ctx's error. A caller that
// waited on a load that failed only because the leading caller's ctx ended
// tries again with its own.
func (c *cache) load(ctx context.Context, k cacheKey, fn func() (acl.Rules, []string, error)) (acl.Rules, []string, error) {
	if !c.enabled() {
		return fn()
	}

	for {
		c.mu.Lock()

		if e, ok := c.liveLocked(k); ok {
			rules, roleIDs := cloneResult(e.rules, e.roleIDs)
			c.mu.Unlock()

			return rules, roleIDs, nil
		}

		if f, ok := c.flights[k]; ok {
			f.waiters++
			c.mu.Unlock()

			select {
			case <-f.done:
			case <-ctx.Done():
				return acl.Rules{}, nil, fmt.Errorf("tether/perm: wait for roles of %s: %w", k.principalID, ctx.Err())
			}

			if f.err != nil {
				if isContextErr(f.err) && ctx.Err() == nil {
					continue
				}

				return acl.Rules{}, nil, f.err
			}

			rules, roleIDs := cloneResult(f.rules, f.roleIDs)

			return rules, roleIDs, nil
		}

		f := &flight{done: make(chan struct{}), err: errLoadAborted}
		c.flights[k] = f
		c.mu.Unlock()

		return c.lead(k, f, fn)
	}
}

// lead runs the load for f and publishes its result to the waiters, even
// when fn panics.
func (c *cache) lead(k cacheKey, f *flight, fn func() (acl.Rules, []string, error)) (acl.Rules, []string, error) {
	defer func() {
		c.finish(k, f)
		close(f.done)
	}()

	rules, roleIDs, err := fn()
	f.rules, f.roleIDs, f.err = rules, roleIDs, err

	if err != nil {
		return acl.Rules{}, nil, err
	}

	// The waiters and the cache read f's slices, so the caller gets copies.
	rules, roleIDs = cloneResult(rules, roleIDs)

	return rules, roleIDs, nil
}

// finish ends f and stores its result unless it failed or a Forget made it
// stale.
func (c *cache) finish(k cacheKey, f *flight) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.flights[k] == f {
		delete(c.flights, k)
	}

	if f.err != nil || f.stale {
		return
	}

	rules, roleIDs := cloneResult(f.rules, f.roleIDs)
	c.storeLocked(k, rules, roleIDs)
}

// liveLocked returns the entry for k unless it has expired, in which case it
// is removed.
func (c *cache) liveLocked(k cacheKey) (*cached, bool) {
	e, ok := c.entries[k]
	if !ok {
		return nil, false
	}

	if !c.now().Before(e.until) {
		c.removeLocked(e)

		return nil, false
	}

	return e, true
}

// storeLocked adds an entry for k, first dropping expired entries and, while
// the cache is full, the oldest.
func (c *cache) storeLocked(k cacheKey, rules acl.Rules, roleIDs []string) {
	if old, ok := c.entries[k]; ok {
		c.removeLocked(old)
	}

	now := c.now()

	for front := c.order.Front(); front != nil; front = c.order.Front() {
		e, ok := front.Value.(*cached)
		if !ok {
			c.order.Remove(front)

			continue
		}

		if now.Before(e.until) && len(c.entries) < c.size {
			break
		}

		c.removeLocked(e)
	}

	e := &cached{key: k, rules: rules, roleIDs: roleIDs, until: now.Add(c.ttl)}
	e.elem = c.order.PushBack(e)
	c.entries[k] = e

	addIndex(c.byPrincipal, k.principalID, k)
	addIndex(c.byTenant, k.tenantKey, k)
}

func (c *cache) removeLocked(e *cached) {
	delete(c.entries, e.key)
	c.order.Remove(e.elem)

	dropIndex(c.byPrincipal, e.key.principalID, e.key)
	dropIndex(c.byTenant, e.key.tenantKey, e.key)
}

// forgetPrincipal drops every entry of principalID, in any tenant and of any
// subject kind, and makes loads of it in progress stale.
func (c *cache) forgetPrincipal(principalID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for k := range c.byPrincipal[principalID] {
		c.removeLocked(c.entries[k])
	}

	c.staleFlightsLocked(func(k cacheKey) bool { return k.principalID == principalID })
}

// forgetRole drops the entries a change to roleID can affect. Roles belong to
// one tenant, so when a cached load resolved roleID, every entry of that
// tenant goes: the change may also be a new parent slug or a rename, which
// reaches principals that did not hold the role before. When no cached load
// resolved it, its tenant is unknown and everything goes.
func (c *cache) forgetRole(roleID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	tenants := make(map[tenantKey]struct{})

	for _, e := range c.entries {
		if slices.Contains(e.roleIDs, roleID) {
			tenants[e.key.tenantKey] = struct{}{}
		}
	}

	if len(tenants) == 0 {
		for _, e := range c.entries {
			c.removeLocked(e)
		}

		c.staleFlightsLocked(func(cacheKey) bool { return true })

		return
	}

	for t := range tenants {
		for k := range c.byTenant[t] {
			c.removeLocked(c.entries[k])
		}
	}

	c.staleFlightsLocked(func(k cacheKey) bool {
		_, ok := tenants[k.tenantKey]

		return ok
	})
}

// staleFlightsLocked marks the loads in progress whose key matches as stale
// and takes them out of the flight table, so the next caller starts afresh.
func (c *cache) staleFlightsLocked(match func(cacheKey) bool) {
	for k, f := range c.flights {
		if match(k) {
			f.stale = true

			delete(c.flights, k)
		}
	}
}

func addIndex[K comparable](idx map[K]map[cacheKey]struct{}, at K, k cacheKey) {
	set, ok := idx[at]
	if !ok {
		set = make(map[cacheKey]struct{}, 1)
		idx[at] = set
	}

	set[k] = struct{}{}
}

func dropIndex[K comparable](idx map[K]map[cacheKey]struct{}, at K, k cacheKey) {
	set := idx[at]
	delete(set, k)

	if len(set) == 0 {
		delete(idx, at)
	}
}

// cloneResult copies a load's result, so no two callers share its slices.
func cloneResult(rules acl.Rules, roleIDs []string) (out acl.Rules, ids []string) {
	return acl.Rules{Publish: slices.Clone(rules.Publish), Subscribe: slices.Clone(rules.Subscribe)}, slices.Clone(roleIDs)
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}
