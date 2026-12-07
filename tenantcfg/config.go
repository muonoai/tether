package tenantcfg

import (
	"errors"
	"fmt"
	"time"
)

// MaxTimeout is the bound Config.Validate holds Timeout under: the broker
// gives a whole CONNECT 10 s, and a read that took all of it would leave
// nothing for the rest.
const MaxTimeout = 10 * time.Second

// Config configures per-tenant config and secrets.
type Config struct {
	// Enabled turns them on. Off, the default, the broker runs on the
	// stored limits alone and nothing reads a Source.
	Enabled bool `yaml:"enabled" json:"enabled"`

	// CacheTTL is how long a value read from the Source is served before it
	// is read again. A stale value is still served while the new read runs
	// in the background, so only a tenant's first read waits. Default 30 s,
	// the tenant resolution cache's.
	CacheTTL time.Duration `yaml:"cache_ttl" json:"cache_ttl"`

	// RetryAfter is how long a failed read is remembered before the next
	// one, so an outage costs one read per value per RetryAfter rather than
	// one per CONNECT. Default 5 s.
	RetryAfter time.Duration `yaml:"retry_after" json:"retry_after"`

	// Timeout bounds one read from the Source. Default 2 s.
	Timeout time.Duration `yaml:"timeout" json:"timeout"`

	// RefreshInterval is how often the values of the tenants with live
	// connections on the node are read again, so a change made in the
	// Source directly reaches connections that never reconnect. Default
	// 30 s.
	RefreshInterval time.Duration `yaml:"refresh_interval" json:"refresh_interval"`
}

// DefaultConfig returns the feature off, with a 30 s cache, a 5 s retry, a
// 2 s read timeout and a 30 s refresh.
func DefaultConfig() Config {
	return Config{
		CacheTTL:        30 * time.Second,
		RetryAfter:      5 * time.Second,
		Timeout:         2 * time.Second,
		RefreshInterval: 30 * time.Second,
	}
}

// withDefaults gives every zero duration DefaultConfig's.
func (c Config) withDefaults() Config {
	d := DefaultConfig()

	if c.CacheTTL == 0 {
		c.CacheTTL = d.CacheTTL
	}

	if c.RetryAfter == 0 {
		c.RetryAfter = d.RetryAfter
	}

	if c.Timeout == 0 {
		c.Timeout = d.Timeout
	}

	if c.RefreshInterval == 0 {
		c.RefreshInterval = d.RefreshInterval
	}

	return c
}

// Validate reports a negative duration, and a Timeout of MaxTimeout or
// more. A zero duration is fine: it gets DefaultConfig's.
func (c Config) Validate() error {
	for _, d := range []struct {
		name string
		v    time.Duration
	}{
		{"cache_ttl", c.CacheTTL}, {"retry_after", c.RetryAfter},
		{"timeout", c.Timeout}, {"refresh_interval", c.RefreshInterval},
	} {
		if d.v < 0 {
			return fmt.Errorf("tenantcfg: %s must not be negative, got %s", d.name, d.v)
		}
	}

	if c.Timeout >= MaxTimeout {
		return fmt.Errorf("tenantcfg: timeout must be under %s (the broker's CONNECT bound), got %s", MaxTimeout, c.Timeout)
	}

	return nil
}

// errClosed is what a read waiting on a closed Cache gets.
var errClosed = errors.New("tenantcfg: cache closed")
