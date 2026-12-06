package events_test

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/warden/assignment"
	wid "github.com/xraph/warden/id"
	"github.com/xraph/warden/role"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/perm"
	"github.com/muonoai/tether/service"
)

// The loader caches grants, and a warden change reaches it only through the
// events: plugin, reactor, then the broker's reload, which forgets the
// cached entry first. Each case makes a change in warden's store directly,
// which fires nothing, checks that the cache still answers with the old
// grants, then fires the hook warden's own admin API fires for that change,
// and checks that the next load sees the change.

// publish returns what the loader grants the key to publish.
func (e *env) publish(t *testing.T, keyID string) []string {
	t.Helper()

	rules, _, err := e.loader.Load(t.Context(), &auth.Identity{
		Tenant: e.tenant, PrincipalKind: auth.PrincipalKindAPIKey, PrincipalID: keyID,
	})
	require.NoError(t, err)

	return rules.Publish
}

func (e *env) getRole(t *testing.T, slug string) *role.Role {
	t.Helper()

	r, err := e.wd.Store().GetRoleBySlug(e.wctx, testOrg, "", slug)
	require.NoError(t, err)

	return r
}

// setPublish replaces a role's publish grants without firing a hook.
func (e *env) setPublish(t *testing.T, slug string, pub ...string) *role.Role {
	t.Helper()

	r := e.getRole(t, slug)
	md := maps.Clone(r.Metadata)
	md[perm.MetadataKey] = map[string]any{"publish": pub, "subscribe": []string{}}
	r.Metadata = md
	require.NoError(t, e.wd.Store().UpdateRole(e.wctx, r))

	return r
}

func TestEveryWardenHookReachesTheLoaderCache(t *testing.T) {
	tests := []struct {
		name string

		// roles are the device's roles at provisioning; before runs ahead of
		// the first load.
		roles  []string
		before func(t *testing.T, e *env)

		// change alters warden silently; fire fires the hook for it.
		change func(t *testing.T, e *env, keyID string) func()

		was, want []string
	}{
		{
			name:  "role created",
			roles: []string{"child"},
			before: func(t *testing.T, e *env) {
				require.NoError(t, e.wd.Store().CreateRole(e.wctx, &role.Role{
					TenantID: testOrg, AppID: testApp, Name: "child", Slug: "child", ParentSlug: "base",
					Metadata: map[string]any{perm.MetadataKey: map[string]any{"publish": []string{"child"}}},
				}))
			},
			change: func(t *testing.T, e *env, _ string) func() {
				e.role(t, "base", acl.Rules{Publish: []string{"base"}})
				r := e.getRole(t, "base")

				return func() { e.wd.Plugins().EmitRoleCreated(e.wctx, r) }
			},
			was: []string{"child"}, want: []string{"child", "base"},
		},
		{
			name:  "role updated",
			roles: []string{"device"},
			change: func(t *testing.T, e *env, _ string) func() {
				r := e.setPublish(t, "device", "new")

				return func() { e.wd.Plugins().EmitRoleUpdated(e.wctx, r) }
			},
			was: []string{"old"}, want: []string{"new"},
		},
		{
			name:  "role deleted",
			roles: []string{"child"},
			before: func(t *testing.T, e *env) {
				e.role(t, "base", acl.Rules{Publish: []string{"base"}})
				require.NoError(t, e.wd.Store().CreateRole(e.wctx, &role.Role{
					TenantID: testOrg, AppID: testApp, Name: "child", Slug: "child", ParentSlug: "base",
					Metadata: map[string]any{perm.MetadataKey: map[string]any{"publish": []string{"child"}}},
				}))
			},
			change: func(t *testing.T, e *env, _ string) func() {
				r := e.getRole(t, "base")
				require.NoError(t, e.wd.Store().DeleteRole(e.wctx, testOrg, r.ID))

				return func() { e.wd.Plugins().EmitRoleDeleted(e.wctx, r.ID) }
			},
			was: []string{"child", "base"}, want: []string{"child"},
		},
		{
			name:  "permission attached",
			roles: []string{"device"},
			change: func(t *testing.T, e *env, _ string) func() {
				r := e.setPublish(t, "device", "new")

				return func() { e.wd.Plugins().EmitPermissionAttached(e.wctx, r.ID, wid.NewPermissionID()) }
			},
			was: []string{"old"}, want: []string{"new"},
		},
		{
			name:  "permission detached",
			roles: []string{"device"},
			change: func(t *testing.T, e *env, _ string) func() {
				r := e.setPublish(t, "device", "new")

				return func() { e.wd.Plugins().EmitPermissionDetached(e.wctx, r.ID, wid.NewPermissionID()) }
			},
			was: []string{"old"}, want: []string{"new"},
		},
		{
			name:  "role assigned",
			roles: []string{"device"},
			before: func(t *testing.T, e *env) {
				e.role(t, "extra", acl.Rules{Publish: []string{"extra"}})
			},
			change: func(t *testing.T, e *env, keyID string) func() {
				a := &assignment.Assignment{
					ID: wid.NewAssignmentID(), TenantID: testOrg, AppID: testApp, RoleID: e.getRole(t, "extra").ID,
					SubjectKind: "api_key", SubjectID: keyID, CreatedAt: time.Now(),
				}
				require.NoError(t, e.wd.Store().CreateAssignment(e.wctx, a))

				return func() { e.wd.Plugins().EmitRoleAssigned(e.wctx, a) }
			},
			was: []string{"old"}, want: []string{"old", "extra"},
		},
		{
			name:  "role unassigned",
			roles: []string{"device", "extra"},
			before: func(t *testing.T, e *env) {
				e.role(t, "extra", acl.Rules{Publish: []string{"extra"}})
			},
			change: func(t *testing.T, e *env, keyID string) func() {
				root := ""
				rows, err := e.wd.Store().ListAssignments(e.wctx, &assignment.ListFilter{
					TenantID: testOrg, NamespacePath: &root, SubjectKind: "api_key", SubjectID: keyID,
				})
				require.NoError(t, err)

				extra := e.getRole(t, "extra").ID

				for _, a := range rows {
					if a.RoleID == extra {
						require.NoError(t, e.wd.Store().DeleteAssignment(e.wctx, testOrg, a.ID))

						return func() { e.wd.Plugins().EmitRoleUnassigned(e.wctx, a) }
					}
				}

				t.Fatal("no assignment of extra")

				return nil
			},
			was: []string{"old", "extra"}, want: []string{"old"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.role(t, "device", acl.Rules{Publish: []string{"old"}})

			if tc.before != nil {
				tc.before(t, e)
			}

			creds := e.provision(t, service.ProvisionInput{Roles: tc.roles})

			assert.ElementsMatch(t, tc.was, e.publish(t, creds.Username))

			fire := tc.change(t, e, creds.Username)
			assert.ElementsMatch(t, tc.was, e.publish(t, creds.Username), "cached until the hook fires")

			fire()
			assert.ElementsMatch(t, tc.want, e.publish(t, creds.Username))
		})
	}
}

// Tether's own role and device admin calls fire the hooks themselves.
func TestTetherAdminCallsReachTheLoaderCache(t *testing.T) {
	e := newEnv(t)
	e.role(t, "device", acl.Rules{Publish: []string{"old"}})
	e.role(t, "extra", acl.Rules{Publish: []string{"extra"}})

	creds := e.provision(t, service.ProvisionInput{Roles: []string{"device"}})
	assert.Equal(t, []string{"old"}, e.publish(t, creds.Username))

	require.NoError(t, e.roles.SetRules(t.Context(), e.tenant, "device", acl.Rules{Publish: []string{"new"}}))
	assert.Equal(t, []string{"new"}, e.publish(t, creds.Username))

	require.NoError(t, e.devices.SetRoles(t.Context(), e.tenant.ID, creds.Device.ID, []string{"device", "extra"}))
	assert.ElementsMatch(t, []string{"new", "extra"}, e.publish(t, creds.Username))

	require.NoError(t, e.devices.SetRoles(t.Context(), e.tenant.ID, creds.Device.ID, []string{"extra"}))
	assert.Equal(t, []string{"extra"}, e.publish(t, creds.Username))
}
