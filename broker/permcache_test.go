package broker

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
)

// forgettingPerms is a PermLoader that is also a PermCache, and records the
// order of its calls.
type forgettingPerms struct {
	*mutablePerms

	mu    sync.Mutex
	calls []string
}

func (f *forgettingPerms) record(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls = append(f.calls, s)
}

func (f *forgettingPerms) log() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return append([]string(nil), f.calls...)
}

func (f *forgettingPerms) Load(ctx context.Context, id *auth.Identity) (acl.Rules, []string, error) {
	f.record("load " + id.PrincipalID)

	return f.mutablePerms.Load(ctx, id)
}

func (f *forgettingPerms) ForgetRole(roleID string) { f.record("forget role " + roleID) }

func (f *forgettingPerms) ForgetPrincipal(principalID string) {
	f.record("forget principal " + principalID)
}

var _ PermCache = (*forgettingPerms)(nil)

func TestReloadForgetsCachedGrantsFirst(t *testing.T) {
	ta := newTenant(tenant.Limits{})
	perms := &forgettingPerms{mutablePerms: newMutablePerms(map[string]acl.Rules{"a": {Subscribe: []string{"x"}}})}
	b := startBrokerDeps(t, auth.NewStatic(map[string]*auth.Identity{"a": ident(ta, "a")}), perms)

	_, _, err := connect5(t, b.Addr().String(), "a-1", "a", true)
	require.NoError(t, err)

	b.ReloadRole(t.Context(), "role_a")
	b.ReloadPrincipal(t.Context(), "akey_a")

	// A role nobody here holds is still forgotten: the cache is not the
	// broker's registry.
	b.ReloadRole(t.Context(), "role_nobody")
	b.ReloadPrincipal(t.Context(), "akey_nobody")

	// Empty IDs reach neither.
	b.ReloadRole(t.Context(), "")
	b.ReloadPrincipal(t.Context(), "")

	assert.Equal(t, []string{
		"load akey_a",
		"forget role role_a", "load akey_a",
		"forget principal akey_a", "load akey_a",
		"forget role role_nobody",
		"forget principal akey_nobody",
	}, perms.log())
}
