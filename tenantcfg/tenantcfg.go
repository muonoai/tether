// Package tenantcfg holds the per-tenant settings and secrets Tether keeps
// outside its own tenant record: the limit overrides the broker applies on
// top of a tenant's stored limits, and any secret a feature needs for one
// tenant (claim-check storage credentials, say).
//
// A Source reads them and a Store also writes them. The extension adapts
// vault to both (extension/vault.go); without one nothing here is used and
// the broker runs on the stored limits alone. The broker never reads a
// Source itself: a Cache sits in front of it, read at CONNECT and refreshed
// in the background, so nothing on the message path waits for one.
package tenantcfg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/muonoai/tether/tenant"
)

// KeyLimits is the config key of a tenant's limit overrides, a JSON object
// in the shape of LimitsOverride.
const KeyLimits = "tether.limits"

// Tenant names a tenant to a Source: its Tether ID and the host
// application's (AppID, ExternalID) pair, the pair keysmith, warden and
// ledger know it by.
type Tenant struct {
	ID         string
	AppID      string
	ExternalID string
}

// TenantOf returns t's names.
func TenantOf(t *tenant.Tenant) Tenant {
	return Tenant{ID: t.ID.String(), AppID: t.AppID, ExternalID: t.ExternalID}
}

// Validate reports a tenant a Source must not be asked about: one with no
// Tether ID or no external ID. A store that keeps per-tenant values beside
// app-wide ones reads an empty tenant as the app, so an empty external ID
// would read or write every tenant's fallback.
func (t Tenant) Validate() error {
	switch {
	case t.ID == "":
		return errors.New("tenantcfg: tenant ID is required")
	case t.ExternalID == "":
		return errors.New("tenantcfg: tenant external ID is required")
	}

	return nil
}

// Source reads a tenant's config and secrets.
//
// Config returns the JSON value of key for the tenant: the tenant's own value
// when it has one, else the app-wide value. A key set for neither, and a
// secret the tenant does not have, return an error wrapping
// tether.ErrNotFound. Any other error is an outage, and a Cache keeps
// serving what it had.
//
// Secrets are the tenant's own: there is no app-wide fallback, so one tenant
// can never read a value set for the app or for another tenant.
type Source interface {
	Config(ctx context.Context, t Tenant, key string) ([]byte, error)
	Secret(ctx context.Context, t Tenant, name string) ([]byte, error)
}

// Store is a Source that also writes the tenant's own values.
//
// SetConfig stores value, a JSON object, as the tenant's own value of key.
// DeleteConfig removes it, so the tenant reads the app-wide value again.
// SetSecret and DeleteSecret do the same for a secret. Deleting what is not
// there is not an error.
type Store interface {
	Source

	SetConfig(ctx context.Context, t Tenant, key string, value []byte) error
	DeleteConfig(ctx context.Context, t Tenant, key string) error
	SetSecret(ctx context.Context, t Tenant, name string, value []byte) error
	DeleteSecret(ctx context.Context, t Tenant, name string) error
}

// LimitsOverride replaces some of a tenant's stored limits (tenant.Limits).
// A nil field leaves the stored value; a set one wins over it, zero
// included, so an override can lift a stored cap as well as lower it. Zero
// means what it means in tenant.Limits: the broker default, or unlimited.
type LimitsOverride struct {
	MaxConnections    *int      `json:"max_connections,omitempty"`
	MessagesPerSecond *float64  `json:"messages_per_second,omitempty"`
	Burst             *int      `json:"burst,omitempty"`
	MaxSessionExpiry  *Duration `json:"max_session_expiry,omitempty"`
	MaxSessions       *int      `json:"max_sessions,omitempty"`
}

// IsZero reports whether o overrides nothing.
func (o LimitsOverride) IsZero() bool {
	return o == LimitsOverride{}
}

// Apply returns l with o's set fields in place of its own.
func (o LimitsOverride) Apply(l tenant.Limits) tenant.Limits {
	if o.MaxConnections != nil {
		l.MaxConnections = *o.MaxConnections
	}

	if o.MessagesPerSecond != nil {
		l.MessagesPerSecond = *o.MessagesPerSecond
	}

	if o.Burst != nil {
		l.Burst = *o.Burst
	}

	if o.MaxSessionExpiry != nil {
		l.MaxSessionExpiry = time.Duration(*o.MaxSessionExpiry)
	}

	if o.MaxSessions != nil {
		l.MaxSessions = *o.MaxSessions
	}

	return l
}

// Validate reports an override whose fields tenant.Limits.Validate would
// refuse: a negative value, or a max_session_expiry above zero and under a
// second. Every field is checked on its own, so an override that passes
// keeps any valid stored limits valid.
func (o LimitsOverride) Validate() error {
	if err := o.Apply(tenant.Limits{}).Validate(); err != nil {
		return fmt.Errorf("tenantcfg: %s: %w", KeyLimits, err)
	}

	return nil
}

// DecodeLimits decodes a KeyLimits value and validates it. Unknown fields
// are refused, so a misspelt key is an error rather than an override that
// silently does nothing.
func DecodeLimits(data []byte) (LimitsOverride, error) {
	var o LimitsOverride

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()

	if err := dec.Decode(&o); err != nil {
		return LimitsOverride{}, fmt.Errorf("tenantcfg: %s: %w", KeyLimits, err)
	}

	if err := o.Validate(); err != nil {
		return LimitsOverride{}, err
	}

	return o, nil
}

// Duration is a time.Duration written as a Go duration string ("24h",
// "90m") in JSON, so an operator editing an override in vault's dashboard
// reads and writes it as text. A JSON number is read as nanoseconds, the way
// tenant.Limits writes it.
type Duration time.Duration

// MarshalJSON writes d as a duration string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return json.Marshal(time.Duration(d).String())
}

// UnmarshalJSON reads a duration string or a number of nanoseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		v, err := time.ParseDuration(s)
		if err != nil {
			return fmt.Errorf("tenantcfg: duration %q: %w", s, err)
		}

		*d = Duration(v)

		return nil
	}

	var n int64
	if err := json.Unmarshal(b, &n); err != nil {
		return fmt.Errorf("tenantcfg: duration must be a string such as \"24h\" or a number of nanoseconds: %w", err)
	}

	*d = Duration(n)

	return nil
}
