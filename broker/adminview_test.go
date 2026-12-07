package broker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/topic"
)

// Subscriptions lists one row per filter of the tenant's sessions, open or
// kept, with the options the client asked for, and nothing of another
// tenant.
func TestSubscriptionsListsOnlyTenant(t *testing.T) {
	ta, tb := newTenant(tenant.Limits{}), newTenant(tenant.Limits{})
	b := startBroker(t,
		map[string]*auth.Identity{"a-dev": ident(ta, "a-dev"), "a-away": ident(ta, "a-away"), "b-dev": ident(tb, "b-dev")},
		map[string]acl.Rules{
			"a-dev":  {Subscribe: []string{"#"}},
			"a-away": {Subscribe: []string{"away/+"}},
			"b-dev":  {Subscribe: []string{"#"}},
		})
	addr := b.Addr().String()
	tenantA := ta.ID.String()

	assert.Empty(t, b.Subscriptions(tenantA))

	dev, _, err := connect5(t, addr, "dev", "a-dev", false)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	sub := paho.SubscribeOptions{Topic: "cmd/#", QoS: 2, NoLocal: true, RetainAsPublished: true, RetainHandling: 2}
	sa, err := dev.Subscribe(ctx, &paho.Subscribe{
		Subscriptions: []paho.SubscribeOptions{sub, {Topic: "$share/g/jobs/+", QoS: 0}},
		Properties:    &paho.SubscribeProperties{SubscriptionIdentifier: new(int)},
	})
	require.NoError(t, err)
	require.Equal(t, []byte{2, 0}, sa.Reasons)

	away, _, err := connect5(t, addr, "away", "a-away", false)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribe5(t, away, "away/+"))
	require.NoError(t, away.Disconnect(&paho.Disconnect{ReasonCode: 0}))
	waitStateDropped(t, b, topic.Namespace(tenantA, "away"))

	// Tenant B with the same client ID and filter.
	bDev, _, err := connect5(t, addr, "dev", "b-dev", true)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribe5(t, bDev, "cmd/#"))

	got := b.Subscriptions(tenantA)
	assert.Equal(t, []SubscriptionInfo{
		{ClientID: "dev", Filter: "$share/g/jobs/+", Connected: true},
		{ClientID: "away", Filter: "away/+", QoS: 1},
		{ClientID: "dev", Filter: "cmd/#", QoS: 2, NoLocal: true, RetainAsPublished: true, RetainHandling: 2, Connected: true},
	}, got)

	assert.Equal(t, []SubscriptionInfo{{ClientID: "dev", Filter: "cmd/#", QoS: 1, Connected: true}}, b.Subscriptions(tb.ID.String()))

	for _, tid := range []string{"", "inline", "ttnt_nobody", tenantA + "/dev", "/"} {
		assert.Empty(t, b.Subscriptions(tid), "tenant %q", tid)
	}
}

// RetainedMessage reads one retained message with its payload and MQTT 5
// properties, of the tenant asked for only.
func TestRetainedMessage(t *testing.T) {
	ta, tb := newTenant(tenant.Limits{}), newTenant(tenant.Limits{})
	b := startBroker(t,
		map[string]*auth.Identity{"a-dev": ident(ta, "a-dev")},
		map[string]acl.Rules{"a-dev": {Publish: []string{"#"}}})
	tenantA, tenantB := ta.ID.String(), tb.ID.String()

	dev, _, err := connect5(t, b.Addr().String(), "dev", "a-dev", true)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), waitTimeout)
	defer cancel()

	format := byte(1)
	_, err = dev.Publish(ctx, &paho.Publish{
		Topic: "s/1", QoS: 1, Retain: true, Payload: []byte("21.5"),
		Properties: &paho.PublishProperties{ContentType: "text/plain", PayloadFormat: &format},
	})
	require.NoError(t, err)

	got, err := b.RetainedMessage(tenantA, "s/1")
	require.NoError(t, err)
	assert.Equal(t, RetainedMessage{Topic: "s/1", QoS: 1, Payload: []byte("21.5"), ContentType: "text/plain", PayloadFormat: &format}, got)

	require.NoError(t, b.Publish(t.Context(), tenantA, "s/2", []byte{0xff, 0x00}, 0, true))

	got, err = b.RetainedMessage(tenantA, "s/2")
	require.NoError(t, err)
	assert.Equal(t, RetainedMessage{Topic: "s/2", Payload: []byte{0xff, 0x00}}, got)

	_, err = b.RetainedMessage(tenantB, "s/1")
	require.ErrorIs(t, err, tether.ErrNotFound, "another tenant's topic is not this one's")

	_, err = b.RetainedMessage(tenantA, "s/none")
	require.ErrorIs(t, err, tether.ErrNotFound)

	for _, name := range []string{"s/#", "", "$SYS/x", "$sys/x"} {
		_, err = b.RetainedMessage(tenantA, name)
		require.ErrorIs(t, err, tether.ErrInvalidInput, "topic %q", name)
	}

	_, err = b.RetainedMessage("ttnt_nobody", "s/1")
	require.ErrorIs(t, err, tether.ErrInvalidInput)
}

func TestSessionExpiryCap(t *testing.T) {
	cfg := testConfig()
	cfg.MaxSessionExpiry = 2 * time.Hour

	b, err := New(cfg, Deps{Auth: auth.NewStatic(nil), Perms: fakePerms{}, Logger: testLogger()})
	require.NoError(t, err)

	assert.Equal(t, uint32(7200), b.SessionExpiryCap(tenant.Limits{}))
	assert.Equal(t, uint32(60), b.SessionExpiryCap(tenant.Limits{MaxSessionExpiry: time.Minute}))
	assert.Equal(t, uint32(7200), b.SessionExpiryCap(tenant.Limits{MaxSessionExpiry: 9 * time.Hour}), "a tenant only lowers the cap")
}

// In a cell, Subscriptions lists the sessions another node serves from the
// cell's store, and RetainedMessage reads a message this node has no cache
// of from the store.
func TestSubscriptionsAndRetainedMessageAcrossCell(t *testing.T) {
	c := startCluster(t, 2)
	tid := c.t1.ID.String()

	dev, _, err := connect5(t, c.addr(0), "dev", "u1", false)
	require.NoError(t, err)
	require.Equal(t, []byte{1}, subscribe5(t, dev, "cmd/#"))

	want := []SubscriptionInfo{{ClientID: "dev", Filter: "cmd/#", QoS: 1, Connected: true}}
	require.Equal(t, want, c.nodes[0].Subscriptions(tid))

	eventually(t, "the subscription to reach the store", func() bool {
		got := c.nodes[1].Subscriptions(tid)

		return len(got) == 1 && got[0] == want[0]
	})
	assert.Empty(t, c.nodes[1].Subscriptions(c.t2.ID.String()))

	require.NoError(t, c.nodes[0].Publish(t.Context(), tid, "r/1", []byte("v1"), 1, true))

	// Node 1 has no connection of t1's, so no cache: the store answers.
	require.Nil(t, c.nodes[1].cluster.cacheOf(tid))

	got, err := c.nodes[1].RetainedMessage(tid, "r/1")
	require.NoError(t, err)
	assert.Equal(t, RetainedMessage{Topic: "r/1", QoS: 1, Payload: []byte("v1")}, got)

	got, err = c.nodes[0].RetainedMessage(tid, "r/1")
	require.NoError(t, err)
	assert.Equal(t, []byte("v1"), got.Payload)

	_, err = c.nodes[1].RetainedMessage(tid, "r/none")
	require.True(t, errors.Is(err, tether.ErrNotFound), "%v", err)
}
