package tenantcfg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/muonoai/tether"
)

// Kind says whether a cached value is a config key or a secret.
type Kind uint8

const (
	// KindConfig is a config key (Source.Config).
	KindConfig Kind = iota + 1
	// KindSecret is a secret (Source.Secret).
	KindSecret
)

func (k Kind) String() string {
	switch k {
	case KindConfig:
		return "config"
	case KindSecret:
		return "secret"
	default:
		return "unknown"
	}
}

// pruneAfter is how many CacheTTLs an entry of a tenant with no live
// connection on the node is kept after its last read.
const pruneAfter = 10

type entryKey struct {
	tenantID string
	kind     Kind
	name     string
}

// entry is one cached value of one tenant.
type entry struct {
	t Tenant

	// has is true once a read answered: found and value then hold the
	// answer, which is kept through failed reads and evictions so a later
	// read can tell whether it changed.
	has   bool
	found bool
	value []byte

	// fetched is when the answer's read started. stale is set by Evict: the
	// answer is served, but read again first chance. gen counts Evicts, so
	// a read that started before one does not clear stale.
	fetched time.Time
	stale   bool
	gen     uint64

	// failed is when the last read failed, zero after a success, and err
	// its error. failing is true from a failure to the next success, so an
	// outage is logged once.
	failed  time.Time
	err     error
	failing bool

	// used is the last time a caller read the entry.
	used time.Time

	// inflight is closed when the read running for the entry ends; nil
	// while none runs.
	inflight chan struct{}
}

// Cache serves a Source's values from memory, so the broker never waits for
// the Source on the message path and rarely at CONNECT.
//
// A value is read once and then served from memory. When it is older than
// CacheTTL the cached answer is still served and a read runs in the
// background, one per value at a time. A value never read, and one Evict
// marked (the tenant just changed), waits for its read, Timeout at most, and
// many callers asking for it at once share that one read. A failed read
// keeps the last answer, which an evicted value then serves, and is not
// tried again for RetryAfter; a value with no answer yet returns the failure
// to every caller until then.
//
// A read in the background whose answer differs from the one held (a value
// changed, added or removed in the Source) calls the OnChange hook, which is
// how a change made in the Source directly reaches connections that are
// already up (Refresh reads the live tenants' values every RefreshInterval).
type Cache struct {
	src        Source
	cfg        Config
	log        *slog.Logger
	now        func() time.Time
	onChange   func(t Tenant, kind Kind, name string)
	validators map[string]func([]byte) error

	ctx    context.Context
	cancel context.CancelFunc

	mu      sync.Mutex
	entries map[entryKey]*entry
}

// CacheOption configures a Cache.
type CacheOption func(*Cache)

// WithLogger sets the logger that hears failed reads. Default: discard.
func WithLogger(l *slog.Logger) CacheOption {
	return func(c *Cache) {
		if l != nil {
			c.log = l
		}
	}
}

// WithOnChange calls fn when a read finds a value that differs from the
// answer held for it. fn runs on the read's goroutine, after the cache's
// lock is released, and must not block for long. A read through Fresh never
// calls it: the caller already has the new value.
func WithOnChange(fn func(t Tenant, kind Kind, name string)) CacheOption {
	return func(c *Cache) { c.onChange = fn }
}

// WithValidator checks every value read for config key: a value fn refuses
// is treated as a failed read, so a bad edit in the Source never replaces
// the last good value. KeyLimits always has DecodeLimits as its validator.
func WithValidator(key string, fn func([]byte) error) CacheOption {
	return func(c *Cache) { c.validators[key] = fn }
}

// withClock sets the cache's clock, for tests.
func withClock(now func() time.Time) CacheOption {
	return func(c *Cache) { c.now = now }
}

// NewCache returns a cache over src. Zero durations in cfg get
// DefaultConfig's; Enabled is not looked at.
func NewCache(src Source, cfg Config, opts ...CacheOption) *Cache {
	ctx, cancel := context.WithCancel(context.Background())

	c := &Cache{
		src:        src,
		cfg:        cfg.withDefaults(),
		log:        slog.New(slog.DiscardHandler),
		now:        time.Now,
		validators: map[string]func([]byte) error{},
		ctx:        ctx,
		cancel:     cancel,
		entries:    make(map[entryKey]*entry),
	}

	c.validators[KeyLimits] = func(b []byte) error {
		_, err := DecodeLimits(b)

		return err
	}

	for _, opt := range opts {
		opt(c)
	}

	return c
}

// Close stops the reads running and refuses new ones. A caller waiting on a
// read gets an error.
func (c *Cache) Close() {
	c.cancel()
}

// Config returns the tenant's value of key, a JSON document, as Source.Config
// does: an error wrapping tether.ErrNotFound when neither the tenant nor the
// app has it.
func (c *Cache) Config(ctx context.Context, t Tenant, key string) ([]byte, error) {
	return c.get(ctx, t, KindConfig, key)
}

// Secret returns the tenant's secret, or an error wrapping tether.ErrNotFound.
func (c *Cache) Secret(ctx context.Context, t Tenant, name string) ([]byte, error) {
	return c.get(ctx, t, KindSecret, name)
}

// Limits returns the tenant's limit overrides; none set is the zero override
// and no error.
func (c *Cache) Limits(ctx context.Context, t Tenant) (LimitsOverride, error) {
	b, err := c.Config(ctx, t, KeyLimits)

	return limitsFrom(b, err)
}

// FreshLimits is Limits read from the Source now, past the cache.
func (c *Cache) FreshLimits(ctx context.Context, t Tenant) (LimitsOverride, error) {
	b, err := c.Fresh(ctx, t, KindConfig, KeyLimits)

	return limitsFrom(b, err)
}

func limitsFrom(b []byte, err error) (LimitsOverride, error) {
	switch {
	case errors.Is(err, tether.ErrNotFound):
		return LimitsOverride{}, nil
	case err != nil:
		return LimitsOverride{}, err
	}

	return DecodeLimits(b)
}

// Fresh reads the value from the Source now, under ctx and Timeout, and
// keeps the answer as the cached one without calling OnChange: it is for a
// caller about to act on the value itself (an admin write telling the cell
// about a change). A failed read changes nothing in the cache.
func (c *Cache) Fresh(ctx context.Context, t Tenant, kind Kind, name string) ([]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	k := entryKey{tenantID: t.ID, kind: kind, name: name}
	start := c.now()

	c.mu.Lock()
	gen := c.entryLocked(k, t).gen
	c.mu.Unlock()

	rctx, cancel := context.WithTimeout(ctx, c.cfg.Timeout)
	defer cancel()

	value, found, err := c.read(rctx, t, kind, name)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()

	e := c.entryLocked(k, t)
	c.storeLocked(e, value, found, start, gen)
	c.mu.Unlock()

	return answer(value, found, kind, name)
}

// Evict marks every cached value of the tenant stale: the next caller waits
// for a new read (and gets the answer held if it fails), and a remembered
// failure is forgotten. The answers stay, so the read can still tell a
// change.
func (c *Cache) Evict(tenantID string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for k, e := range c.entries {
		if k.tenantID != tenantID {
			continue
		}

		e.stale = true
		e.gen++
		e.failed = time.Time{}
	}
}

// Refresh starts a background read of every due value of the live tenants
// (their Tether IDs), and drops the entries of every other tenant that no
// caller read for ten CacheTTLs. The extension calls it every
// RefreshInterval with the node's live tenants.
func (c *Cache) Refresh(live []string) {
	isLive := make(map[string]bool, len(live))
	for _, id := range live {
		isLive[id] = true
	}

	now := c.now()

	c.mu.Lock()
	defer c.mu.Unlock()

	for k, e := range c.entries {
		if !isLive[k.tenantID] {
			if e.inflight == nil && now.Sub(e.used) >= pruneAfter*c.cfg.CacheTTL {
				delete(c.entries, k)
			}

			continue
		}

		if c.dueLocked(e, now) {
			c.startLocked(k, e)
		}
	}
}

// get serves the value from the cache, starting a read when it is due or
// never read.
func (c *Cache) get(ctx context.Context, t Tenant, kind Kind, name string) ([]byte, error) {
	if err := t.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	k := entryKey{tenantID: t.ID, kind: kind, name: name}
	now := c.now()

	c.mu.Lock()

	e := c.entryLocked(k, t)
	e.used = now

	recentFailure := !e.failed.IsZero() && now.Sub(e.failed) < c.cfg.RetryAfter

	// An answer is served at once unless Evict marked it: a tenant change
	// was just made, and the next caller waits for the read, so it sees
	// the change. A stale answer whose read just failed is served too.
	if e.has && (!e.stale || recentFailure) {
		if c.dueLocked(e, now) {
			c.startLocked(k, e)
		}

		value, found := e.value, e.found
		c.mu.Unlock()

		return answer(value, found, kind, name)
	}

	if !e.has && recentFailure {
		err := e.err
		c.mu.Unlock()

		return nil, err
	}

	ch := c.startLocked(k, e)
	c.mu.Unlock()

	select {
	case <-ch:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.ctx.Done():
		return nil, errClosed
	}

	// The read's answer, or, when it failed, the answer held before it.
	c.mu.Lock()
	value, found, has, err := e.value, e.found, e.has, e.err
	c.mu.Unlock()

	if !has {
		if err == nil {
			err = errClosed
		}

		return nil, err
	}

	return answer(value, found, kind, name)
}

// answer turns a cached answer into what a caller gets: a copy of the value,
// or tether.ErrNotFound.
func answer(value []byte, found bool, kind Kind, name string) ([]byte, error) {
	if !found {
		return nil, fmt.Errorf("tenantcfg: %s %q: %w", kind, name, tether.ErrNotFound)
	}

	return bytes.Clone(value), nil
}

// entryLocked returns the entry for k, made if there is none. The tenant's
// names are the latest a caller gave.
func (c *Cache) entryLocked(k entryKey, t Tenant) *entry {
	e := c.entries[k]
	if e == nil {
		e = &entry{}
		c.entries[k] = e
	}

	e.t = t

	return e
}

// dueLocked reports whether e should be read again now: its answer is stale
// or older than CacheTTL, no read runs, and no failure is younger than
// RetryAfter.
func (c *Cache) dueLocked(e *entry, now time.Time) bool {
	if e.inflight != nil {
		return false
	}

	if !e.failed.IsZero() && now.Sub(e.failed) < c.cfg.RetryAfter {
		return false
	}

	return !e.has || e.stale || now.Sub(e.fetched) >= c.cfg.CacheTTL
}

// startLocked starts a read of e in the background, unless one runs, and
// returns the channel closed when it ends.
func (c *Cache) startLocked(k entryKey, e *entry) chan struct{} {
	if e.inflight != nil {
		return e.inflight
	}

	ch := make(chan struct{})
	e.inflight = ch

	go c.fetch(k, e, ch, e.gen)

	return ch
}

// fetch reads e from the Source and stores what it found.
func (c *Cache) fetch(k entryKey, e *entry, ch chan struct{}, gen uint64) {
	start := c.now()

	c.mu.Lock()
	t := e.t
	c.mu.Unlock()

	ctx, cancel := context.WithTimeout(c.ctx, c.cfg.Timeout)
	value, found, err := c.read(ctx, t, k.kind, k.name)

	cancel()

	c.mu.Lock()

	if err != nil {
		logIt := !e.failing

		e.failed, e.err, e.failing = c.now(), err, true
		e.inflight = nil

		close(ch)
		c.mu.Unlock()

		if c.ctx.Err() == nil {
			c.logFailure(t, k, err, logIt)
		}

		return
	}

	recovered := e.failing
	changed := c.storeLocked(e, value, found, start, gen)

	e.inflight = nil

	close(ch)
	c.mu.Unlock()

	if recovered {
		c.log.Info("tether: tenant config read again after failures",
			slog.String("tenant", t.ID), slog.String("kind", k.kind.String()), slog.String("name", k.name))
	}

	if changed && c.onChange != nil && c.ctx.Err() == nil {
		c.onChange(t, k.kind, k.name)
	}
}

// storeLocked keeps a successful read's answer and reports whether it
// differs from the one held before. The answer stays stale when an Evict
// came after the read started.
func (c *Cache) storeLocked(e *entry, value []byte, found bool, start time.Time, gen uint64) bool {
	changed := e.has && (e.found != found || !bytes.Equal(e.value, value))

	e.has, e.found, e.value = true, found, value
	e.fetched = start
	e.failed, e.err, e.failing = time.Time{}, nil, false

	if e.gen == gen {
		e.stale = false
	}

	return changed
}

// read asks the Source and validates what it got. Not found is an answer,
// not an error.
func (c *Cache) read(ctx context.Context, t Tenant, kind Kind, name string) (value []byte, found bool, err error) {
	switch kind {
	case KindConfig:
		value, err = c.src.Config(ctx, t, name)
	case KindSecret:
		value, err = c.src.Secret(ctx, t, name)
	default:
		return nil, false, fmt.Errorf("%w: tenantcfg: unknown kind %d", tether.ErrInvalidInput, kind)
	}

	switch {
	case errors.Is(err, tether.ErrNotFound):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	}

	if v := c.validators[name]; kind == KindConfig && v != nil {
		if verr := v(value); verr != nil {
			return nil, false, fmt.Errorf("%w: %w", tether.ErrInvalidInput, verr)
		}
	}

	return bytes.Clone(value), true, nil
}

// logFailure logs a failed read: at Warn when it starts an outage of the
// value, at Debug while the outage goes on.
func (c *Cache) logFailure(t Tenant, k entryKey, err error, first bool) {
	attrs := []any{
		slog.String("tenant", t.ID), slog.String("kind", k.kind.String()),
		slog.String("name", k.name), slog.Any("error", err),
	}

	if first {
		c.log.Warn("tether: could not read tenant config, serving the last value read", attrs...)

		return
	}

	c.log.Debug("tether: tenant config read failed again", attrs...)
}
