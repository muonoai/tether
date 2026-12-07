// Package tenant defines the Tether tenant model and its store interface.
package tenant

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/id"
)

// Limits caps what one tenant may do. A zero value means "use the broker
// default", except MaxConnections and MaxSessions, where zero means
// unlimited.
//
// Limits holds plain value types only, so stores can persist it as JSON.
type Limits struct {
	// MaxConnections is the most concurrent MQTT connections the tenant may
	// hold. Zero means unlimited.
	MaxConnections int `json:"max_connections,omitempty"`

	// MessagesPerSecond is the sustained publish rate of the whole tenant on
	// one broker node: every connection of the tenant on that node draws from
	// one budget. Zero means the broker default, and the broker has no default
	// rate, so zero means unlimited.
	MessagesPerSecond float64 `json:"messages_per_second,omitempty"`

	// Burst is how many publishes the tenant may send at once on one node,
	// on top of MessagesPerSecond. Zero means MessagesPerSecond rounded up,
	// and at least one.
	Burst int `json:"burst,omitempty"`

	// MaxSessionExpiry caps the session expiry a client may request, in
	// whole seconds, and only lowers the broker's own cap. A 5.0 client
	// that asks for more is told the capped value in its CONNACK; a 3.1.1
	// persistent session gets the cap as its expiry. Zero means the
	// broker's cap. A positive value under a second is invalid: it would
	// round down to zero seconds and end every session at disconnect. A
	// change reaches connections made after it.
	MaxSessionExpiry time.Duration `json:"max_session_expiry,omitempty"`

	// MaxSessions is the most sessions the tenant may hold on one broker
	// node: its open connections plus the kept sessions of disconnected
	// persistent clients. A CONNECT that would start a new session over it
	// is refused (0x97, 3.1.1: server unavailable); a client coming back to
	// its own session is not. Zero means unlimited.
	MaxSessions int `json:"max_sessions,omitempty"`

	// ClaimThreshold is the payload size in bytes above which the tenant's
	// QoS 1 and 2 messages and retained messages are claim-checked: in a
	// cell whose broker has a claim store, the payload goes to object
	// storage and the cell's log and retained bucket carry a reference.
	// Zero means the broker's threshold (512 KiB by default). A change
	// reaches each node with the tenant's next update or CONNECT there.
	ClaimThreshold int `json:"claim_threshold,omitempty"`
}

// Tenant is one isolated customer of the broker. The (AppID, ExternalID) pair
// is unique and maps the tenant to the host application's own identifier.
type Tenant struct {
	ID         id.TenantID `json:"id"`
	AppID      string      `json:"app_id"`
	ExternalID string      `json:"external_id"`
	Name       string      `json:"name"`
	Enabled    bool        `json:"enabled"`
	Limits     Limits      `json:"limits"`

	// Cell names the cell the tenant is placed in (cell.Cell.Name). Empty
	// means the deployment's default cell: a deployment of one cell never
	// sets it, and a node with placement on reads it as the default cell
	// its config names. A node of any other cell refuses the tenant's
	// clients with a redirect.
	Cell string `json:"cell,omitempty"`

	// Hostname is the DNS name the tenant's clients connect to, the TLS
	// server name an SNI router routes by: lowercase, unique among tenants
	// when set. Empty gives the tenant none.
	Hostname string `json:"hostname,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// Validate reports whether the limits can be stored. None may be negative,
// since the limiter would read a negative value as unlimited, and a positive
// MaxSessionExpiry must be at least a second. The returned error names the
// problem and is not a tether sentinel; the caller wraps it with
// tether.ErrInvalidInput.
func (l Limits) Validate() error {
	switch {
	case l.MaxConnections < 0, l.MessagesPerSecond < 0, l.Burst < 0, l.MaxSessionExpiry < 0, l.MaxSessions < 0,
		l.ClaimThreshold < 0:
		return errors.New("limits must not be negative")
	case l.MaxSessionExpiry > 0 && l.MaxSessionExpiry < time.Second:
		return errors.New("max_session_expiry must be zero or at least one second")
	}

	return nil
}

// Validate reports whether t can be stored: it must be non-nil, carry an ID,
// have valid Limits, a Cell that is empty or a valid cell name, and a
// Hostname that is empty or a lowercase DNS name (CheckHostname). The
// returned error names the problem and is not a tether sentinel, so this
// package does not import the root package. A store wraps it with
// tether.ErrInvalidInput.
func (t *Tenant) Validate() error {
	if t == nil {
		return errors.New("tenant is required")
	}

	if t.ID.IsNil() {
		return errors.New("tenant ID is required")
	}

	if err := t.Limits.Validate(); err != nil {
		return fmt.Errorf("tenant limits: %w", err)
	}

	if t.Cell != "" {
		if err := cell.CheckName(t.Cell); err != nil {
			return fmt.Errorf("tenant cell: %w", err)
		}
	}

	if t.Hostname != "" {
		if err := CheckHostname(t.Hostname); err != nil {
			return fmt.Errorf("tenant hostname: %w", err)
		}
	}

	return nil
}

// maxHostname is the longest DNS name, without the trailing dot.
const maxHostname = 253

// CheckHostname reports whether name is a hostname a tenant can hold: a DNS
// name of at most 253 bytes, in lowercase, with no trailing dot, whose
// labels are 1 to 63 letters, digits and hyphens that neither start nor end
// with a hyphen. Lowercase only, because a TLS server name is compared
// without case and a stored name must match one way. A wildcard is not a
// hostname. The error is not a tether sentinel.
func CheckHostname(name string) error {
	if name == "" {
		return errors.New("hostname is empty")
	}

	if len(name) > maxHostname {
		return fmt.Errorf("hostname is %d bytes, the limit is %d", len(name), maxHostname)
	}

	for label := range strings.SplitSeq(name, ".") {
		if label == "" || len(label) > 63 {
			return fmt.Errorf("hostname %q has a label of %d bytes, a label holds 1 to 63", name, len(label))
		}

		if label[0] == '-' || label[len(label)-1] == '-' {
			return fmt.Errorf("hostname %q has a label that starts or ends with a hyphen", name)
		}

		for i := range len(label) {
			c := label[i]
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
				return fmt.Errorf("hostname %q may only hold lowercase letters, digits, hyphens and dots", name)
			}
		}
	}

	return nil
}

// ListFilter pages through tenants. Limit zero means no limit. Negative
// values are invalid. A non-empty Cell keeps only the tenants whose Cell is
// exactly that name; tenants with no cell are never matched by it.
type ListFilter struct {
	Limit  int
	Offset int
	Cell   string
}

// Validate reports whether the filter is usable: Limit and Offset must not be
// negative. A store wraps the error with tether.ErrInvalidInput.
func (f ListFilter) Validate() error {
	if f.Limit < 0 {
		return errors.New("limit must not be negative")
	}

	if f.Offset < 0 {
		return errors.New("offset must not be negative")
	}

	if f.Cell != "" {
		if err := cell.CheckName(f.Cell); err != nil {
			return fmt.Errorf("cell filter: %w", err)
		}
	}

	return nil
}

// Store persists tenants.
//
// Errors wrap the sentinels in the root tether package: a missing record
// wraps tether.ErrNotFound, a duplicate (AppID, ExternalID) or a duplicate
// non-empty Hostname wraps tether.ErrConflict, and a nil record or zero ID
// wraps tether.ErrInvalidInput.
type Store interface {
	// CreateTenant stores t. It sets CreatedAt and UpdatedAt on t when they
	// are zero, and normalises set ones to UTC at microsecond precision.
	// An existing tenant ID also returns tether.ErrConflict.
	CreateTenant(ctx context.Context, t *Tenant) error

	// GetTenant returns the tenant with the given ID.
	GetTenant(ctx context.Context, tenantID id.TenantID) (*Tenant, error)

	// GetTenantByExternal returns the tenant mapped to the host
	// application's (appID, externalID) pair.
	GetTenantByExternal(ctx context.Context, appID, externalID string) (*Tenant, error)

	// GetTenantByHostname returns the tenant whose Hostname is hostname. An
	// empty hostname is never found.
	GetTenantByHostname(ctx context.Context, hostname string) (*Tenant, error)

	// UpdateTenant replaces the stored tenant with t, keeps the stored
	// CreatedAt, and sets UpdatedAt to now, or to a microsecond past the
	// stored UpdatedAt when that is not before now: a tenant's UpdatedAt
	// grows with every write, in the order the writes land, whatever the
	// writers' clocks say, so it orders the tenant's snapshots (a cell node
	// drops a snapshot older than the one it holds). Moving the tenant to an
	// (AppID, ExternalID) pair or a Hostname another tenant holds returns
	// tether.ErrConflict.
	UpdateTenant(ctx context.Context, t *Tenant) error

	// DeleteTenant removes the tenant. It does not cascade to devices; the
	// service layer refuses to delete a tenant that still has any.
	DeleteTenant(ctx context.Context, tenantID id.TenantID) error

	// ListTenants returns tenants ordered by CreatedAt ascending, then ID.
	ListTenants(ctx context.Context, f ListFilter) ([]*Tenant, error)
}
