package tenantcfg_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/tenantcfg"
)

func ptr[T any](v T) *T { return &v }

func TestLimitsOverrideApply(t *testing.T) {
	stored := tenant.Limits{MaxConnections: 10, MessagesPerSecond: 5, Burst: 5, MaxSessionExpiry: time.Hour, MaxSessions: 20}

	assert.Equal(t, stored, tenantcfg.LimitsOverride{}.Apply(stored), "an empty override changes nothing")

	d := tenantcfg.Duration(2 * time.Hour)
	o := tenantcfg.LimitsOverride{MaxConnections: ptr(0), Burst: ptr(9), MaxSessionExpiry: &d}

	got := o.Apply(stored)
	assert.Equal(t, tenant.Limits{MaxConnections: 0, MessagesPerSecond: 5, Burst: 9, MaxSessionExpiry: 2 * time.Hour, MaxSessions: 20}, got,
		"a set zero lifts the stored cap, unset fields keep theirs")
}

func TestLimitsOverrideValidate(t *testing.T) {
	short := tenantcfg.Duration(500 * time.Millisecond)

	for _, bad := range []tenantcfg.LimitsOverride{
		{MaxConnections: ptr(-1)},
		{MessagesPerSecond: ptr(-0.5)},
		{MaxSessionExpiry: &short},
	} {
		require.Error(t, bad.Validate())
	}

	require.NoError(t, tenantcfg.LimitsOverride{MaxConnections: ptr(0)}.Validate())
}

func TestDecodeLimits(t *testing.T) {
	o, err := tenantcfg.DecodeLimits([]byte(`{"max_connections": 3, "max_session_expiry": "24h"}`))
	require.NoError(t, err)
	assert.Equal(t, 3, *o.MaxConnections)
	assert.Equal(t, tenantcfg.Duration(24*time.Hour), *o.MaxSessionExpiry)

	// Nanoseconds, the way tenant.Limits writes it, read too.
	o, err = tenantcfg.DecodeLimits([]byte(`{"max_session_expiry": 3600000000000}`))
	require.NoError(t, err)
	assert.Equal(t, tenantcfg.Duration(time.Hour), *o.MaxSessionExpiry)

	o, err = tenantcfg.DecodeLimits([]byte(`{}`))
	require.NoError(t, err)
	assert.True(t, o.IsZero())

	_, err = tenantcfg.DecodeLimits([]byte(`{"max_conections": 3}`))
	require.Error(t, err, "a misspelt key is refused, not ignored")

	_, err = tenantcfg.DecodeLimits([]byte(`{"max_session_expiry": "soon"}`))
	require.Error(t, err)

	// The encoding round-trips, with the duration as text.
	b, err := json.Marshal(tenantcfg.LimitsOverride{MaxSessionExpiry: ptr(tenantcfg.Duration(90 * time.Minute))})
	require.NoError(t, err)
	assert.JSONEq(t, `{"max_session_expiry": "1h30m0s"}`, string(b))
}

func TestConfigValidate(t *testing.T) {
	require.NoError(t, tenantcfg.DefaultConfig().Validate())
	require.NoError(t, tenantcfg.Config{Enabled: true}.Validate(), "zero durations get the defaults")
	require.Error(t, tenantcfg.Config{CacheTTL: -time.Second}.Validate())
	require.Error(t, tenantcfg.Config{Timeout: 10 * time.Second}.Validate())
}
