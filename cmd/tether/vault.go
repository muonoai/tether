package main

import (
	"context"
	"fmt"

	"github.com/xraph/forge"
	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"
	"github.com/xraph/forge/extensions/dashboard/contract/dispatcher"
	"github.com/xraph/grove"
	_ "github.com/xraph/grove/drivers/sqlitedriver/sqlitemigrate" // vault's SQLite store leaves Migrate's executor to us
	vaultext "github.com/xraph/vault/extension"
	vaultstore "github.com/xraph/vault/store"
	vaultpostgres "github.com/xraph/vault/store/postgres"
	vaultsqlite "github.com/xraph/vault/store/sqlite"
)

// vaultExtension is vault's extension on the binary's database, with vault's
// tables migrated at Start. Vault's extension never migrates them itself, so
// without this a fresh database has no tables for the first override.
type vaultExtension struct {
	*vaultext.Extension

	store vaultstore.Store

	// dashboard adds vault's dashboard pages, which only --insecure-admin
	// does (see RegisterContractContributor).
	dashboard bool
}

// RegisterContractContributor adds vault's dashboard pages only when the
// binary runs with --insecure-admin. Vault's intents check no caller and act
// on the whole of vault's app, so on a dashboard with its auth off (the
// default) anyone who reaches the HTTP port could write secrets or lift a
// tenant's limit override, past the admin token. Tether's own pages refuse
// that caller, and vault's are left out to match. --insecure-admin already
// serves every dashboard caller as an operator, so they go in there.
func (e *vaultExtension) RegisterContractContributor(
	disp *dispatcher.Dispatcher, reg dashcontract.Registry, wreg dashcontract.WardenRegistry,
) error {
	if !e.dashboard {
		return nil
	}

	return e.Extension.RegisterContractContributor(disp, reg, wreg)
}

// Start migrates vault's tables, then starts vault. It runs before Tether's
// Start, since Tether depends on vault.
func (e *vaultExtension) Start(ctx context.Context) error {
	if err := e.store.Migrate(ctx); err != nil {
		return fmt.Errorf("tether: migrate vault: %w", err)
	}

	return e.Extension.Start(ctx)
}

// sharedStore is a vault store on a database the binary owns. Vault's Stop
// closes its store, and with it the grove database, while keysmith, warden
// and the rest may still be stopping on it. The binary closes the database
// itself once the app has stopped, so Close here does nothing.
type sharedStore struct {
	vaultstore.Store
}

// Close leaves the database open for the binary to close.
func (sharedStore) Close() error { return nil }

// newVault returns vault's extension with its store on db, built for db's
// driver, and its REST routes off. Its dashboard pages go in only with
// dashboard, which is --insecure-admin. Vault's own config section (vault:
// in the config file, app_id and encryption_key_env among it) still applies.
func newVault(db *grove.DB, dashboard bool) (forge.Extension, error) {
	var st vaultstore.Store

	switch name := db.Driver().Name(); name {
	case "pg":
		st = vaultpostgres.New(db)
	case "sqlite":
		st = vaultsqlite.New(db)
	default:
		return nil, fmt.Errorf("tether: vault has no store for the %q driver", name)
	}

	st = sharedStore{Store: st}

	return &vaultExtension{
		Extension: vaultext.New(vaultext.WithStore(st), vaultext.WithDisableRoutes()),
		store:     st,
		dashboard: dashboard,
	}, nil
}
