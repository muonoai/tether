package perm

import "time"

// SetCacheClock replaces the clock the loader's cache reads. Call it before
// the loader is used.
func SetCacheClock(l *Loader, now func() time.Time) { l.cache.now = now }

// SetCacheLimits replaces the cache's TTL and size. Call it before the loader
// is used.
func SetCacheLimits(l *Loader, ttl time.Duration, size int) {
	l.cache.ttl = ttl
	l.cache.size = size
}

// CacheLen returns how many loads the cache holds.
func CacheLen(l *Loader) int {
	l.cache.mu.Lock()
	defer l.cache.mu.Unlock()

	return len(l.cache.entries)
}

// CacheWaiters returns how many callers are waiting on loads in progress.
func CacheWaiters(l *Loader) int {
	l.cache.mu.Lock()
	defer l.cache.mu.Unlock()

	n := 0
	for _, f := range l.cache.flights {
		n += f.waiters
	}

	return n
}
