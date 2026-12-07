package contract

import (
	"fmt"
	"math"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/perm"
	"github.com/muonoai/tether/tenant"
)

// The types in this file are the wire shapes of the intents. The React
// plugin consumes them, so the JSON names are camelCase and stable; change
// one and the plugin's types change with it. llm.txt lists them per intent.

// Ack answers a command with nothing to return.
type Ack struct {
	OK bool `json:"ok"`
}

// Limits caps what one tenant may do. Zero means the broker default, and
// unlimited for maxConnections, messagesPerSecond and maxSessions (see
// tenant.Limits). claimThreshold is in bytes.
type Limits struct {
	MaxConnections          int     `json:"maxConnections"`
	MessagesPerSecond       float64 `json:"messagesPerSecond"`
	Burst                   int     `json:"burst"`
	MaxSessionExpirySeconds int64   `json:"maxSessionExpirySeconds"`
	MaxSessions             int     `json:"maxSessions"`
	ClaimThreshold          int     `json:"claimThreshold"`
}

// Tenant is one isolated customer of the broker.
type Tenant struct {
	ID         string    `json:"id"`
	AppID      string    `json:"appId"`
	ExternalID string    `json:"externalId"`
	Name       string    `json:"name"`
	Enabled    bool      `json:"enabled"`
	Limits     Limits    `json:"limits"`
	Cell       string    `json:"cell,omitempty"`
	Hostname   string    `json:"hostname,omitempty"`
	CreatedAt  time.Time `json:"createdAt"`
	UpdatedAt  time.Time `json:"updatedAt"`
}

// Cell is a registered cell: one NATS cluster and its brokers, where the
// tenants placed in it live.
type Cell struct {
	Name            string    `json:"name"`
	ServerReference string    `json:"serverReference,omitempty"`
	Address         string    `json:"address,omitempty"`
	Self            bool      `json:"self"`
	Default         bool      `json:"default"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

// Placement is the answering node's view of the deployment's cells:
// Enabled false on a deployment of one cell, where every tenant is served
// everywhere and Cell and DefaultCell are empty.
type Placement struct {
	Enabled     bool   `json:"enabled"`
	Cell        string `json:"cell,omitempty"`
	DefaultCell string `json:"defaultCell,omitempty"`
}

// Device is one MQTT client identity inside a tenant. It never carries the
// key's secret; only Credentials does, once.
type Device struct {
	ID        string         `json:"id"`
	TenantID  string         `json:"tenantId"`
	Name      string         `json:"name"`
	KeyID     string         `json:"keyId"`
	ClientID  string         `json:"clientId,omitempty"`
	Roles     []string       `json:"roles"`
	Metadata  map[string]any `json:"metadata,omitempty"`
	CreatedAt time.Time      `json:"createdAt"`
	UpdatedAt time.Time      `json:"updatedAt"`
}

// Credentials is the answer of devices.provision and devices.rotate: the
// device, the MQTT username (its keysmith key ID) and the raw key, the MQTT
// password. It is shown once and kept nowhere.
type Credentials struct {
	Device   Device `json:"device"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// Client is one of a tenant's sessions on this node.
type Client struct {
	ClientID             string     `json:"clientId"`
	Username             string     `json:"username,omitempty"`
	DeviceID             string     `json:"deviceId,omitempty"`
	Remote               string     `json:"remote,omitempty"`
	Connected            bool       `json:"connected"`
	ProtocolVersion      int        `json:"protocolVersion"`
	Subscriptions        []string   `json:"subscriptions"`
	ConnectedAt          *time.Time `json:"connectedAt,omitempty"`
	SessionExpirySeconds uint32     `json:"sessionExpirySeconds"`
}

// Retained is one retained message, without its payload.
type Retained struct {
	Topic string `json:"topic"`
	Size  int    `json:"size"`
	QoS   int    `json:"qos"`
}

// Stats is the answer of overview.stats. Scope is "tenant" with a TenantID,
// or "node" with Tenants, the number of tenants, and every other count
// summed over them.
type Stats struct {
	Scope         string `json:"scope"`
	TenantID      string `json:"tenantId,omitempty"`
	Tenants       *int   `json:"tenants,omitempty"`
	Connected     int    `json:"connected"`
	Sessions      int    `json:"sessions"`
	Subscriptions int    `json:"subscriptions"`
	Retained      int    `json:"retained"`
	MessagesIn    uint64 `json:"messagesIn"`
	MessagesOut   uint64 `json:"messagesOut"`
}

// Subscription is one subscription of one of a tenant's sessions: one row
// per filter. NoLocal, RetainAsPublished and RetainHandling are the MQTT 5
// options, all zero for a 3.1.1 client.
type Subscription struct {
	ClientID          string `json:"clientId"`
	Filter            string `json:"filter"`
	QoS               int    `json:"qos"`
	NoLocal           bool   `json:"noLocal"`
	RetainAsPublished bool   `json:"retainAsPublished"`
	RetainHandling    int    `json:"retainHandling"`
	Identifier        int    `json:"identifier,omitempty"`
	Connected         bool   `json:"connected"`
}

// RetainedMessage is one retained message with the head of its payload:
// at most retainedPreviewBytes of it, base64 in JSON, with Truncated set
// when there is more. Size is the whole payload's length.
type RetainedMessage struct {
	Topic         string `json:"topic"`
	QoS           int    `json:"qos"`
	Size          int    `json:"size"`
	Payload       []byte `json:"payload"`
	Truncated     bool   `json:"truncated"`
	ContentType   string `json:"contentType,omitempty"`
	PayloadFormat *int   `json:"payloadFormat,omitempty"`
}

// RateFigures are per-second rates of traffic, from two samples of the
// cumulative counters one load interval apart.
type RateFigures struct {
	MessagesInPerSec  float64 `json:"messagesInPerSec"`
	MessagesOutPerSec float64 `json:"messagesOutPerSec"`
	BytesInPerSec     float64 `json:"bytesInPerSec"`
	BytesOutPerSec    float64 `json:"bytesOutPerSec"`
}

// Rates is the answer of rates.get: Scope "tenant" with a TenantID, or
// "cell" for every tenant on every node this node knows. At is when this
// node read them.
type Rates struct {
	Scope    string    `json:"scope"`
	TenantID string    `json:"tenantId,omitempty"`
	At       time.Time `json:"at"`
	RateFigures
}

// Quota is a tenant's limits next to what it uses of them. Connections and
// MessagesInPerSec are the cell's, as the limits count them; Sessions is
// this node's, since MaxSessions is a limit per node. Burst and
// SessionExpirySeconds are what the broker applies where a limit is zero.
// Share is the part of the rate and burst this node may spend: 1 outside a
// cell.
type Quota struct {
	TenantID             string  `json:"tenantId"`
	NodeID               string  `json:"nodeId"`
	Limits               Limits  `json:"limits"`
	Burst                int     `json:"burst"`
	SessionExpirySeconds uint32  `json:"sessionExpirySeconds"`
	Connections          int     `json:"connections"`
	Sessions             int     `json:"sessions"`
	MessagesInPerSec     float64 `json:"messagesInPerSec"`
	Share                float64 `json:"share"`
}

// Node is one node of the cell as the answering node sees it: itself live,
// every other node from its latest load report. The counters are each
// node's since its own start.
type Node struct {
	NodeID            string      `json:"nodeId"`
	Self              bool        `json:"self"`
	StartedAt         time.Time   `json:"startedAt"`
	At                time.Time   `json:"at"`
	Connections       int         `json:"connections"`
	MessagesIn        uint64      `json:"messagesIn"`
	MessagesOut       uint64      `json:"messagesOut"`
	BytesIn           uint64      `json:"bytesIn"`
	BytesOut          uint64      `json:"bytesOut"`
	ConnectionSeconds int64       `json:"connectionSeconds"`
	Rates             RateFigures `json:"rates"`
	// PinnedTenants is the tenants the node is reserved for (large-tenant
	// pinning), never null; empty for a node open to every tenant. Advertise
	// is the address it sends redirected clients to, "" when it sets none.
	PinnedTenants []string `json:"pinnedTenants"`
	Advertise     string   `json:"advertise"`
}

// TopicRules is a role's topic grants. Each list is never null.
type TopicRules struct {
	RoleSlug  string   `json:"roleSlug"`
	Publish   []string `json:"publish"`
	Subscribe []string `json:"subscribe"`
}

// Role is a role of a tenant with its topic grants. Each list is never null.
type Role struct {
	Slug       string   `json:"slug"`
	Name       string   `json:"name"`
	ParentSlug string   `json:"parentSlug,omitempty"`
	Publish    []string `json:"publish"`
	Subscribe  []string `json:"subscribe"`
}

// Lists. Paged lists echo the effective limit and offset, so a client knows
// the page size when it sent none: a full page may have a next one.
type (
	// TenantList is the answer of tenants.list.
	TenantList struct {
		Items  []Tenant `json:"items"`
		Limit  int      `json:"limit"`
		Offset int      `json:"offset"`
	}

	// DeviceList is the answer of devices.list.
	DeviceList struct {
		Items  []Device `json:"items"`
		Limit  int      `json:"limit"`
		Offset int      `json:"offset"`
	}

	// ClientList is the answer of clients.list.
	ClientList struct {
		Items []Client `json:"items"`
	}

	// RoleList is the answer of roles.list.
	RoleList struct {
		Items []Role `json:"items"`
	}

	// RetainedList is the answer of retained.list.
	RetainedList struct {
		Items []Retained `json:"items"`
	}

	// SubscriptionList is the answer of subscriptions.list.
	SubscriptionList struct {
		Items []Subscription `json:"items"`
	}

	// CellList is the answer of cells.list.
	CellList struct {
		Placement Placement `json:"placement"`
		Items     []Cell    `json:"items"`
	}

	// NodeList is the answer of nodes.list. Clustered is false for a
	// broker that runs alone, whose one row is named "single".
	NodeList struct {
		Clustered bool   `json:"clustered"`
		Items     []Node `json:"items"`
	}
)

// Inputs. Params (queries) and payload (commands) decode into the same
// struct, so an input names its tenant the same way everywhere.

// PageInput pages tenants.list. Zero limit means the default page.
type PageInput struct {
	Limit  int `json:"limit"`
	Offset int `json:"offset"`
}

// TenantRef names a tenant: tenants.get, tenants.delete, clients.list,
// quotas.get.
type TenantRef struct {
	TenantID string `json:"tenantId"`
}

// StatsInput is overview.stats and rates.get. An empty TenantID is the
// total over every tenant, for an operator.
type StatsInput struct {
	TenantID string `json:"tenantId"`
}

// CreateTenantInput is tenants.create.
type CreateTenantInput struct {
	AppID      string `json:"appId"`
	ExternalID string `json:"externalId"`
	Name       string `json:"name"`
	Limits     Limits `json:"limits"`

	// Cell is where the tenant lives, the default cell when empty.
	Cell string `json:"cell"`

	// Hostname is the TLS server name the tenant's clients connect with,
	// for SNI routing to its cell. Optional, unique when set.
	Hostname string `json:"hostname"`
}

// UpdateTenantInput is tenants.update. A field left out stays as it is; a
// present Limits replaces all four limits.
type UpdateTenantInput struct {
	TenantID string  `json:"tenantId"`
	Name     *string `json:"name"`
	Enabled  *bool   `json:"enabled"`
	Limits   *Limits `json:"limits"`

	// Hostname replaces the tenant's hostname ("" clears it). Moving the
	// tenant to another cell is tenants.place.
	Hostname *string `json:"hostname"`
}

// PlaceTenantInput is tenants.place.
type PlaceTenantInput struct {
	TenantID string `json:"tenantId"`
	Cell     string `json:"cell"`
}

// ReleaseTenantInput is tenants.release. Cell is the cell the tenant left,
// and the node answering must be one of its nodes: the dashboard cannot pick
// which node serves it, so the operator names the cell they mean to empty.
type ReleaseTenantInput struct {
	TenantID string `json:"tenantId"`
	Cell     string `json:"cell"`
}

// TenantRelease is what tenants.release took out of the answering node's
// cell. Messages are the tenant's retained messages, deleted here: post
// {"messages": [...]} as it is to POST /v1/tenants/{id}/retained/import on a
// node of ToCell to retain them there. Error is set when a step failed and
// the release has to run again (what was already taken is still listed).
type TenantRelease struct {
	TenantID  string                    `json:"tenantId"`
	FromCell  string                    `json:"fromCell"`
	ToCell    string                    `json:"toCell"`
	Sessions  int                       `json:"sessions"`
	LogPurged bool                      `json:"logPurged"`
	Messages  []broker.ReleasedRetained `json:"messages"`
	Error     string                    `json:"error,omitempty"`
}

// CellRef names a cell: cells.delete.
type CellRef struct {
	Name string `json:"name"`
}

// CellTenantsInput is cells.tenants.
type CellTenantsInput struct {
	Name   string `json:"name"`
	Limit  int    `json:"limit"`
	Offset int    `json:"offset"`
}

// CreateCellInput is cells.create.
type CreateCellInput struct {
	Name            string `json:"name"`
	ServerReference string `json:"serverReference"`
	Address         string `json:"address"`
}

// UpdateCellInput is cells.update. A field left out stays as it is.
type UpdateCellInput struct {
	Name            string  `json:"name"`
	ServerReference *string `json:"serverReference"`
	Address         *string `json:"address"`
}

// DeviceListInput is devices.list.
type DeviceListInput struct {
	TenantID string `json:"tenantId"`
	Limit    int    `json:"limit"`
	Offset   int    `json:"offset"`
}

// DeviceRef names a device: devices.get, devices.delete.
type DeviceRef struct {
	TenantID string `json:"tenantId"`
	DeviceID string `json:"deviceId"`
}

// ProvisionInput is devices.provision.
type ProvisionInput struct {
	TenantID  string     `json:"tenantId"`
	Name      string     `json:"name"`
	ClientID  string     `json:"clientId"`
	Roles     []string   `json:"roles"`
	ExpiresAt *time.Time `json:"expiresAt"`
}

// RotateInput is devices.rotate. The old key keeps working for
// GraceSeconds; zero takes keysmith's default.
type RotateInput struct {
	TenantID     string `json:"tenantId"`
	DeviceID     string `json:"deviceId"`
	GraceSeconds int64  `json:"graceSeconds"`
}

// RevokeInput is devices.revoke.
type RevokeInput struct {
	TenantID string `json:"tenantId"`
	DeviceID string `json:"deviceId"`
	Reason   string `json:"reason"`
}

// SetDeviceRolesInput is devices.roles.set. Roles is the device's whole set
// of role slugs: required, and [] removes them all.
type SetDeviceRolesInput struct {
	TenantID string   `json:"tenantId"`
	DeviceID string   `json:"deviceId"`
	Roles    []string `json:"roles"`
}

// RoleRef names a role: roles.topics.get and roles.delete.
type RoleRef struct {
	TenantID string `json:"tenantId"`
	RoleSlug string `json:"roleSlug"`
}

// CreateRoleInput is roles.create. Name defaults to the slug, ParentSlug
// names a role of the same tenant to inherit from, and the lists are the
// role's topic grants (both optional, empty grants nothing).
type CreateRoleInput struct {
	TenantID   string   `json:"tenantId"`
	Slug       string   `json:"slug"`
	Name       string   `json:"name"`
	ParentSlug string   `json:"parentSlug"`
	Publish    []string `json:"publish"`
	Subscribe  []string `json:"subscribe"`
}

// SetTopicsInput is roles.topics.set. It replaces both lists, so both are
// required; [] clears one.
type SetTopicsInput struct {
	TenantID  string   `json:"tenantId"`
	RoleSlug  string   `json:"roleSlug"`
	Publish   []string `json:"publish"`
	Subscribe []string `json:"subscribe"`
}

// ClientRef names a client: clients.kick, sessions.delete.
type ClientRef struct {
	TenantID string `json:"tenantId"`
	ClientID string `json:"clientId"`
}

// RetainedListInput is retained.list. An empty Filter is "#", every topic
// but $SYS.
type RetainedListInput struct {
	TenantID string `json:"tenantId"`
	Filter   string `json:"filter"`
}

// SubscriptionListInput is subscriptions.list. A ClientID narrows the list
// to that session's subscriptions.
type SubscriptionListInput struct {
	TenantID string `json:"tenantId"`
	ClientID string `json:"clientId"`
}

// RetainedRef names a retained topic: retained.get, retained.delete.
type RetainedRef struct {
	TenantID string `json:"tenantId"`
	Topic    string `json:"topic"`
}

// maxSeconds is the most seconds a time.Duration can hold.
const maxSeconds = math.MaxInt64 / int64(time.Second)

// seconds converts a count of seconds from the wire to a Duration. A negative
// count, or one too large to represent, is invalid input.
func seconds(name string, n int64) (time.Duration, error) {
	if n < 0 || n > maxSeconds {
		return 0, fmt.Errorf("%w: %s must be between 0 and %d", tether.ErrInvalidInput, name, maxSeconds)
	}

	return time.Duration(n) * time.Second, nil
}

// toLimits converts wire limits to tenant limits. Negative limits are
// invalid: the limiter would read them as "unlimited".
func toLimits(l Limits) (tenant.Limits, error) {
	if l.MaxConnections < 0 || l.MessagesPerSecond < 0 || l.Burst < 0 || l.MaxSessions < 0 || l.ClaimThreshold < 0 {
		return tenant.Limits{}, fmt.Errorf("%w: limits must not be negative", tether.ErrInvalidInput)
	}

	expiry, err := seconds("maxSessionExpirySeconds", l.MaxSessionExpirySeconds)
	if err != nil {
		return tenant.Limits{}, err
	}

	return tenant.Limits{
		MaxConnections:    l.MaxConnections,
		MessagesPerSecond: l.MessagesPerSecond,
		Burst:             l.Burst,
		MaxSessionExpiry:  expiry,
		MaxSessions:       l.MaxSessions,
		ClaimThreshold:    l.ClaimThreshold,
	}, nil
}

func fromLimits(l tenant.Limits) Limits {
	return Limits{
		MaxConnections:          l.MaxConnections,
		MessagesPerSecond:       l.MessagesPerSecond,
		Burst:                   l.Burst,
		MaxSessionExpirySeconds: int64(l.MaxSessionExpiry / time.Second),
		MaxSessions:             l.MaxSessions,
		ClaimThreshold:          l.ClaimThreshold,
	}
}

func fromTenant(t *tenant.Tenant) Tenant {
	return Tenant{
		ID:         t.ID.String(),
		AppID:      t.AppID,
		ExternalID: t.ExternalID,
		Name:       t.Name,
		Enabled:    t.Enabled,
		Limits:     fromLimits(t.Limits),
		Cell:       t.Cell,
		Hostname:   t.Hostname,
		CreatedAt:  t.CreatedAt,
		UpdatedAt:  t.UpdatedAt,
	}
}

func fromDevice(d *device.Device) Device {
	roles := d.Roles
	if roles == nil {
		roles = []string{}
	}

	return Device{
		ID:        d.ID.String(),
		TenantID:  d.TenantID.String(),
		Name:      d.Name,
		KeyID:     d.KeyID,
		ClientID:  d.ClientID,
		Roles:     roles,
		Metadata:  d.Metadata,
		CreatedAt: d.CreatedAt,
		UpdatedAt: d.UpdatedAt,
	}
}

func fromRole(r *perm.RoleInfo) Role {
	return Role{
		Slug:       r.Slug,
		Name:       r.Name,
		ParentSlug: r.ParentSlug,
		Publish:    strs(r.Publish),
		Subscribe:  strs(r.Subscribe),
	}
}

func fromClient(c broker.ClientInfo) Client {
	subs := c.Subscriptions
	if subs == nil {
		subs = []string{}
	}

	out := Client{
		ClientID:             c.ClientID,
		Username:             c.Username,
		DeviceID:             c.DeviceID,
		Remote:               c.Remote,
		Connected:            c.Connected,
		ProtocolVersion:      int(c.ProtocolVersion),
		Subscriptions:        subs,
		SessionExpirySeconds: c.SessionExpiry,
	}

	if !c.ConnectedAt.IsZero() {
		at := c.ConnectedAt
		out.ConnectedAt = &at
	}

	return out
}

// strs returns s, or an empty list for nil, so the JSON has [] and not null.
func strs(s []string) []string {
	if s == nil {
		return []string{}
	}

	return s
}
