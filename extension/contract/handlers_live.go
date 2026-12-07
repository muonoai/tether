package contract

import (
	"context"
	"time"

	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"

	"github.com/muonoai/tether/api"
	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/limits"
)

// The Phase 3 pages: subscriptions, one retained message, quotas, live rates
// and the cell's nodes. None of them asks a database, warden, keysmith or
// ledger anything the message path depends on, and none adds work per
// PUBLISH: the rates and the other nodes' numbers come from the load
// reports the broker keeps anyway (broker.Broker.Nodes, TenantRates), the
// subscriptions of sessions on other nodes from the cell's session store,
// the way clients.list reads them.

// Scope of a Rates answer for every tenant.
const scopeCell = "cell"

// retainedPreviewBytes is the most payload retained.get returns. A retained
// message can be as large as the broker's packet size (1 MiB by default);
// the page shows the head and says it was cut.
const retainedPreviewBytes = 64 << 10

func subscriptionsListHandler(sp ServicesProvider) handlerFunc[SubscriptionListInput, SubscriptionList] {
	return func(ctx context.Context, in SubscriptionListInput, _ dashcontract.Principal) (SubscriptionList, error) {
		s, err := services(sp)
		if err != nil {
			return SubscriptionList{}, err
		}

		tid, err := liveTenant(ctx, s, in.TenantID)
		if err != nil {
			return SubscriptionList{}, err
		}

		subs := s.Broker.Subscriptions(tid)
		items := make([]Subscription, 0, len(subs))

		for _, sub := range subs {
			if in.ClientID != "" && sub.ClientID != in.ClientID {
				continue
			}

			items = append(items, fromSubscription(sub))
		}

		return SubscriptionList{Items: items}, nil
	}
}

func retainedGetHandler(sp ServicesProvider) handlerFunc[RetainedRef, RetainedMessage] {
	return func(ctx context.Context, in RetainedRef, _ dashcontract.Principal) (RetainedMessage, error) {
		s, err := services(sp)
		if err != nil {
			return RetainedMessage{}, err
		}

		tid, err := liveTenant(ctx, s, in.TenantID)
		if err != nil {
			return RetainedMessage{}, err
		}

		if missing := required("topic", in.Topic); missing != nil {
			return RetainedMessage{}, missing
		}

		m, err := s.Broker.RetainedMessage(tid, in.Topic)
		if err != nil {
			return RetainedMessage{}, brokerFail(s, "read retained", err)
		}

		return fromRetainedMessage(m), nil
	}
}

// quotasGetHandler is quotas.get: the tenant's limits as the broker enforces
// them (vault's overrides included) and its use of each, counted the way the
// broker counts it.
func quotasGetHandler(sp ServicesProvider) handlerFunc[TenantRef, Quota] {
	return func(ctx context.Context, in TenantRef, _ dashcontract.Principal) (Quota, error) {
		s, err := services(sp)
		if err != nil {
			return Quota{}, err
		}

		if _, err = tenantID(in.TenantID); err != nil {
			return Quota{}, err
		}

		if !s.Broker.Running() {
			return Quota{}, errBrokerDown()
		}

		t, err := loadTenant(ctx, s, in.TenantID)
		if err != nil {
			return Quota{}, err
		}

		// The limits the broker enforces: the stored ones with the tenant's
		// overrides from its per-tenant config on top.
		lim := s.Tenants.Effective(ctx, t).Limits
		tid := t.ID.String()
		local := s.Broker.Stats(tid)

		return Quota{
			TenantID:             tid,
			NodeID:               s.Broker.NodeID(),
			Limits:               fromLimits(lim),
			Burst:                limits.Burst(lim),
			SessionExpirySeconds: s.Broker.SessionExpiryCap(lim),
			Connections:          local.Connected + s.Broker.RemoteConnections(tid),
			Sessions:             local.Sessions,
			MessagesInPerSec:     s.Broker.TenantRates(tid).MessagesInPerSec,
			Share:                s.Limits.Share(tid),
		}, nil
	}
}

// ratesGetHandler is rates.get: one tenant's rates over the cell, or for an
// operator who names no tenant every tenant's over every node. Like
// overview.stats, an absent tenantId means every tenant only there, and it
// is a sum, never rows. The plugin polls it.
func ratesGetHandler(g *gate) handlerFunc[StatsInput, Rates] {
	return func(ctx context.Context, in StatsInput, p dashcontract.Principal) (Rates, error) {
		s, err := services(g.sp)
		if err != nil {
			return Rates{}, err
		}

		if !s.Broker.Running() {
			return Rates{}, errBrokerDown()
		}

		if g.operator && in.TenantID == "" {
			var sum broker.Rates

			for _, n := range s.Broker.Nodes() {
				addRates(&sum, n.Rates)
			}

			return Rates{Scope: scopeCell, At: time.Now(), RateFigures: fromRates(sum)}, nil
		}

		raw, err := g.tenantFor(ctx, s, p, in.TenantID)
		if err != nil {
			return Rates{}, err
		}

		t, err := loadTenant(ctx, s, raw)
		if err != nil {
			return Rates{}, err
		}

		tid := t.ID.String()

		return Rates{Scope: scopeTenant, TenantID: tid, At: time.Now(), RateFigures: fromRates(s.Broker.TenantRates(tid))}, nil
	}
}

// nodesListHandler is nodes.list, for operators: every node's totals cover
// every tenant on it.
func nodesListHandler(sp ServicesProvider) handlerFunc[struct{}, NodeList] {
	return func(_ context.Context, _ struct{}, _ dashcontract.Principal) (NodeList, error) {
		s, err := services(sp)
		if err != nil {
			return NodeList{}, err
		}

		if !s.Broker.Running() {
			return NodeList{}, errBrokerDown()
		}

		return nodeList(s, s.Broker.Nodes()), nil
	}
}

// nodeList converts the broker's view of the cell. Outside a cell the broker
// names its one row "", which the list names as the broker does elsewhere
// (audit events, metering): "single".
func nodeList(s *api.Services, nodes []broker.NodeUsage) NodeList {
	out := NodeList{Items: make([]Node, 0, len(nodes))}

	for _, n := range nodes {
		name := n.NodeID
		if n.Self {
			out.Clustered = name != ""

			if name == "" {
				name = s.Broker.NodeID()
			}
		}

		out.Items = append(out.Items, Node{
			NodeID:            name,
			Self:              n.Self,
			StartedAt:         n.StartedAt,
			At:                n.At,
			Connections:       n.Connections,
			MessagesIn:        n.Totals.MessagesIn,
			MessagesOut:       n.Totals.MessagesOut,
			BytesIn:           n.Totals.BytesIn,
			BytesOut:          n.Totals.BytesOut,
			ConnectionSeconds: int64(n.Totals.ConnectionTime / time.Second),
			Rates:             fromRates(n.Rates),
			PinnedTenants:     strs(n.PinnedTenants),
			Advertise:         n.Advertise,
		})
	}

	return out
}

func addRates(sum *broker.Rates, r broker.Rates) {
	sum.MessagesInPerSec += r.MessagesInPerSec
	sum.MessagesOutPerSec += r.MessagesOutPerSec
	sum.BytesInPerSec += r.BytesInPerSec
	sum.BytesOutPerSec += r.BytesOutPerSec
}

func fromRates(r broker.Rates) RateFigures {
	return RateFigures{
		MessagesInPerSec:  r.MessagesInPerSec,
		MessagesOutPerSec: r.MessagesOutPerSec,
		BytesInPerSec:     r.BytesInPerSec,
		BytesOutPerSec:    r.BytesOutPerSec,
	}
}

func fromSubscription(sub broker.SubscriptionInfo) Subscription {
	return Subscription{
		ClientID:          sub.ClientID,
		Filter:            sub.Filter,
		QoS:               int(sub.QoS),
		NoLocal:           sub.NoLocal,
		RetainAsPublished: sub.RetainAsPublished,
		RetainHandling:    int(sub.RetainHandling),
		Identifier:        sub.Identifier,
		Connected:         sub.Connected,
	}
}

func fromRetainedMessage(m broker.RetainedMessage) RetainedMessage {
	out := RetainedMessage{
		Topic:       m.Topic,
		QoS:         int(m.QoS),
		Size:        len(m.Payload),
		Payload:     m.Payload,
		ContentType: m.ContentType,
	}

	if len(out.Payload) > retainedPreviewBytes {
		out.Payload = out.Payload[:retainedPreviewBytes]
		out.Truncated = true
	}

	if out.Payload == nil {
		out.Payload = []byte{}
	}

	if m.PayloadFormat != nil {
		f := int(*m.PayloadFormat)
		out.PayloadFormat = &f
	}

	return out
}
