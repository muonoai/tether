package extension

import (
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/metering"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/placement"
	"github.com/muonoai/tether/tenantcfg"
)

// DefaultBasePath is where the REST API mounts when the config names no
// base path.
const DefaultBasePath = "/tether"

// Config configures the Tether extension. It loads from "extensions.tether"
// (or "tether") in the app's config, layered over DefaultConfig and under
// the options passed to New.
type Config struct {
	// BasePath prefixes every REST route: the admin API under
	// <base>/v1/tenants and the device endpoint <base>/v1/publish.
	BasePath string `json:"base_path" yaml:"base_path"`

	// DisableRoutes mounts no REST routes at all. The broker still runs.
	DisableRoutes bool `json:"disable_routes" yaml:"disable_routes"`

	// GroveDatabase names the grove database in the DI container the store
	// is built on. Empty uses the container's default one. WithStore
	// overrides both.
	GroveDatabase string `json:"grove_database" yaml:"grove_database"`

	// DisableMigrate stops Start from migrating the store, for a host that
	// runs Tether's migration group itself. Migrate and Rollback then refuse
	// to run. WithDisableMigrate sets the same thing.
	DisableMigrate bool `json:"disable_migrate" yaml:"disable_migrate"`

	// Broker configures the MQTT listeners and protocol limits.
	Broker broker.Config `json:"broker" yaml:"broker"`

	// JWT turns on authsome JWT authentication next to device keys: a CONNECT
	// whose password is a JWT is checked against the identity provider's
	// JWKS, any other password goes to keysmith. The zero value leaves it off.
	// See auth.JWTConfig for the fields.
	JWT auth.JWTConfig `json:"jwt" yaml:"jwt"`

	// DashboardOperators makes every signed-in dashboard user an operator:
	// they may act on any tenant and create, change and delete tenants.
	// Without it a dashboard user is confined to the tenant their session
	// names. WithDashboardOperators sets the same thing.
	DashboardOperators bool `json:"dashboard_operators" yaml:"dashboard_operators"`

	// Cluster makes this node one broker of a cell over NATS and JetStream
	// (package cluster): sessions, QoS 1 and 2 messages, retained messages
	// and shared subscriptions live in the cell, so a client can connect to
	// any node. Off while cluster.enabled is false, the default, and then
	// the broker runs alone as before. See cluster.Config for the keys;
	// log_max_age (default 7 days) is how long an offline session's
	// messages wait in the log. WithCluster sets the same thing.
	Cluster cluster.Config `json:"cluster" yaml:"cluster"`

	// Metering sends each tenant's usage (messages and bytes in and out,
	// connection minutes) to ledger every interval, under the tenant's host
	// pair. Off while metering.enabled is false, the default. On, Start
	// needs ledger's extension in the app (ErrLedgerRequired). See
	// metering.Config for the keys. WithMetering sets the same thing.
	Metering metering.Config `json:"metering" yaml:"metering"`

	// Entitlements refuses a CONNECT with 0x97 for a tenant whose ledger
	// plan does not include every listed feature, and disconnects its live
	// clients with 0x97 at the next check. Off while entitlements.enabled is
	// false, the default. On, Start needs ledger's extension in the app
	// (ErrLedgerRequired). See metering.EntitlementConfig for the keys.
	// WithEntitlements sets the same thing.
	Entitlements metering.EntitlementConfig `json:"entitlements" yaml:"entitlements"`

	// Audit records connects, disconnects, refused CONNECTs, ACL denials,
	// takeovers and admin changes in chronicle. Off while audit.enabled is
	// false, the default. On, Start needs chronicle's extension in the app
	// (ErrChronicleRequired). See audit.Config for the keys. WithAudit sets
	// the same thing.
	Audit audit.Config `json:"audit" yaml:"audit"`

	// TenantConfig keeps per-tenant limit overrides and secrets in vault:
	// the broker enforces a tenant's stored limits with its overrides on
	// top, read at CONNECT from a cache and refreshed every 30 s, never per
	// message. Off while tenant_config.enabled is false, the default, and
	// then the stored limits are all there is. On, Start needs vault's
	// extension in the app (ErrVaultRequired), or a store passed with
	// WithTenantConfigStore. See tenantcfg.Config for the keys.
	// WithTenantConfig sets the same thing.
	TenantConfig tenantcfg.Config `json:"tenant_config" yaml:"tenant_config"`

	// ClaimCheck keeps large payloads out of the cell: a QoS 1 or 2 payload
	// or a retained one over the tenant's threshold (512 KiB by default)
	// goes to trove, compressed and encrypted, and the log and the retained
	// bucket carry a reference. Off while claim_check.enabled is false, the
	// default. On, it needs the cluster and a trove (ErrTroveRequired). See
	// ClaimCheckConfig for the keys. WithClaimCheck sets the same thing.
	ClaimCheck ClaimCheckConfig `json:"claim_check" yaml:"claim_check"`

	// Placement makes this node one cell among several, where every tenant
	// lives in exactly one cell (tenant.Tenant.Cell): a CONNECT of a tenant
	// that lives elsewhere gets 0x9C use another server with the home cell's
	// Server Reference (3.1.1: server unavailable), a tenant that moves away
	// has its clients here disconnected with 0x9D server moved, and an HTTP
	// publish for it is 421. Off while placement.enabled is false, the
	// default. On, placement.default_cell is required, and placement.cell
	// unless cluster.cell names the node's cell. See placement.Config.
	// WithPlacement sets the same thing.
	Placement placement.Config `json:"placement" yaml:"placement"`

	// Certs turns on a CA per tenant that issues device client
	// certificates, the admin routes that drive it, and login with those
	// certificates on the TLS listener (which must have
	// broker.tls.client_auth: request). Off while certs.enabled is false,
	// the default, and then the certificate routes answer 501. On, it
	// needs certs.encryption_key, 32 random bytes in base64 that seal every
	// CA's private key; every node of a cell needs the same one. See
	// pki.Config for the keys. WithCerts sets the same thing.
	Certs pki.Config `json:"certs" yaml:"certs"`

	// RequireConfig makes Register fail when the app's config has no
	// tether section.
	RequireConfig bool `json:"-" yaml:"-"`
}

// DefaultConfig returns the base path "/tether", broker.DefaultConfig (TCP on
// :1883, 1 MiB packets, 7 day session cap, 1 KiB topics),
// cluster.DefaultConfig (off), and metering, entitlements, audit and
// placement at their packages' defaults (all off), tenant config at
// tenantcfg.DefaultConfig (off), and certs at pki.DefaultConfig (off).
func DefaultConfig() Config {
	return Config{
		BasePath:     DefaultBasePath,
		Broker:       broker.DefaultConfig(),
		Cluster:      cluster.DefaultConfig(),
		Metering:     metering.DefaultConfig(),
		Entitlements: metering.DefaultEntitlementConfig(),
		Audit:        audit.DefaultConfig(),
		TenantConfig: tenantcfg.DefaultConfig(),
		Placement:    placement.DefaultConfig(),
		Certs:        pki.DefaultConfig(),
	}
}
