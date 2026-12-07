package broker

import (
	"cmp"
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/muonoai/tether/cluster"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/topic"
)

// Admin reads for the dashboard: a tenant's subscriptions, one retained
// message with its payload, and the session expiry cap a tenant gets. Like
// the operations in admin.go they take a Tether tenant ID, check no
// permissions, and never touch another tenant's state. None of them runs on
// the message path.

// SubscriptionInfo is one subscription of one of a tenant's sessions.
type SubscriptionInfo struct {
	// ClientID is the session's client ID as the tenant's devices see it.
	ClientID string `json:"client_id"`

	// Filter is the topic filter without the tenant. A shared subscription
	// keeps its "$share/<group>/" prefix.
	Filter string `json:"filter"`

	// QoS is the maximum QoS the subscription was granted.
	QoS byte `json:"qos"`

	// NoLocal, RetainAsPublished and RetainHandling are the MQTT 5
	// subscription options; a 3.1.1 subscription has them all zero.
	NoLocal           bool `json:"no_local,omitempty"`
	RetainAsPublished bool `json:"retain_as_published,omitempty"`
	RetainHandling    byte `json:"retain_handling,omitempty"`

	// Identifier is the MQTT 5 subscription identifier, 0 for none.
	Identifier int `json:"identifier,omitempty"`

	// Connected is true when the session has an open connection, on this
	// node or, in a cell, on another one.
	Connected bool `json:"connected"`
}

// RetainedMessage is one retained message with its payload.
type RetainedMessage struct {
	// Topic is the message's topic as the tenant's devices see it.
	Topic string

	// QoS is the QoS the message was published with.
	QoS byte

	// Payload is the message body. It is a copy.
	Payload []byte

	// ContentType is the MQTT 5 content type, "" when the publisher sent
	// none.
	ContentType string

	// PayloadFormat is the MQTT 5 payload format indicator (1 says the
	// payload is UTF-8), nil when the publisher sent none.
	PayloadFormat *byte
}

// Subscriptions lists the subscriptions of tenantID's sessions, sorted by
// filter and then by client ID: the open connections and the kept sessions
// that Clients lists, one row per filter. Before Start, after Stop and for a
// malformed tenant ID it returns nil.
//
// In cluster mode it covers the whole cell the way Clients does: this
// node's sessions from mochi, every other one from the cell's session store.
// A clean session (3.1.1 clean session, or 5.0 with expiry 0) never writes
// its subscriptions to the store, so one that another node serves is not
// listed here (Clients lists it with no subscriptions). If the store cannot
// be read in time, this node's sessions alone are listed. It reads the store
// once per call, so it costs one pass over the tenant's session keys.
func (b *Broker) Subscriptions(tenantID string) []SubscriptionInfo {
	if !validTenant(tenantID) {
		return nil
	}

	srv := b.running()
	if srv == nil {
		return nil
	}

	prefix := tenantID + "/"
	seen := make(map[string]struct{})

	var out []SubscriptionInfo

	for nsID, cl := range srv.Clients.GetAll() {
		if cl.Net.Inline {
			continue
		}

		raw, ok := strings.CutPrefix(nsID, prefix)
		if !ok || raw == "" {
			continue
		}

		seen[raw] = struct{}{}
		connected := !cl.Closed()

		for filter, sub := range cl.State.Subscriptions.GetAll() {
			rel, ok := topic.Strip(tenantID, filter)
			if !ok {
				continue
			}

			out = append(out, fromMochiSub(raw, rel, sub, connected))
		}
	}

	if b.cluster != nil {
		out = b.cellSubscriptions(out, seen, tenantID)
	}

	slices.SortFunc(out, func(x, y SubscriptionInfo) int {
		return cmp.Or(strings.Compare(x.Filter, y.Filter), strings.Compare(x.ClientID, y.ClientID))
	})

	return out
}

// cellSubscriptions adds the subscriptions of the tenant's sessions in the
// cell's store whose client IDs are not in seen (this node's, already read
// from mochi). When the store cannot be read it returns local unchanged.
func (b *Broker) cellSubscriptions(local []SubscriptionInfo, seen map[string]struct{}, tenantID string) []SubscriptionInfo {
	n := b.cluster

	ctx, cancel := context.WithTimeout(context.Background(), sessionWriteWait)
	defer cancel()

	entries, err := n.Sessions.Entries(ctx, tenantID)
	if err != nil {
		n.log.Warn("tether: listing the tenant's subscriptions in the cell failed", slog.String("tenant", tenantID), slog.Any("error", err))

		return local
	}

	out := local

	for _, e := range entries {
		if _, ok := seen[e.ClientID]; ok {
			continue
		}

		rec := e.Record
		connected := rec.Owner != "" && rec.DisconnectedAt.IsZero()

		for _, sr := range rec.Subscriptions {
			out = append(out, fromSubRecord(e.ClientID, sr, connected))
		}
	}

	return out
}

func fromMochiSub(clientID, filter string, sub packets.Subscription, connected bool) SubscriptionInfo {
	return SubscriptionInfo{
		ClientID:          clientID,
		Filter:            filter,
		QoS:               sub.Qos,
		NoLocal:           sub.NoLocal,
		RetainAsPublished: sub.RetainAsPublished,
		RetainHandling:    sub.RetainHandling,
		Identifier:        sub.Identifier,
		Connected:         connected,
	}
}

func fromSubRecord(clientID string, sr cluster.SubRecord, connected bool) SubscriptionInfo {
	return SubscriptionInfo{
		ClientID:          clientID,
		Filter:            sr.Filter,
		QoS:               sr.QoS,
		NoLocal:           sr.NoLocal,
		RetainAsPublished: sr.RetainAsPublished,
		RetainHandling:    sr.RetainHandling,
		Identifier:        sr.Identifier,
		Connected:         connected,
	}
}

// RetainedMessage returns tenantID's retained message on topicName with its
// payload. A topic that fails topic.Valid, or one under "$SYS", is
// tether.ErrInvalidInput; nothing retained there (and a stopped broker) is
// tether.ErrNotFound.
//
// In cluster mode the message comes from this node's cache when the cache
// of the tenant is loaded and holds it, and from the cell's store otherwise
// (an error wrapping cluster.ErrUnavailable when the store cannot be read).
func (b *Broker) RetainedMessage(tenantID, topicName string) (RetainedMessage, error) {
	ns, err := b.namespaceName(tenantID, topicName)
	if err != nil {
		return RetainedMessage{}, err
	}

	srv := b.running()
	if srv == nil {
		return RetainedMessage{}, noRetained(topicName)
	}

	if b.cluster != nil && !b.cluster.cachedRetained(tenantID, ns) {
		return b.storedRetained(tenantID, topicName)
	}

	pk, ok := srv.Topics.Retained.Get(ns)
	if !ok {
		return RetainedMessage{}, noRetained(topicName)
	}

	out := RetainedMessage{
		Topic:       topicName,
		QoS:         pk.FixedHeader.Qos,
		Payload:     slices.Clone(pk.Payload),
		ContentType: pk.Properties.ContentType,
	}

	if pk.Properties.PayloadFormatFlag {
		f := pk.Properties.PayloadFormat
		out.PayloadFormat = &f
	}

	return out, nil
}

// storedRetained is RetainedMessage read from the cell's store, for a node
// whose cache of the tenant is not loaded or does not hold the topic.
func (b *Broker) storedRetained(tenantID, topicName string) (RetainedMessage, error) {
	ctx, cancel := context.WithTimeout(context.Background(), retainedAdminWait)
	defer cancel()

	msgs, err := b.cluster.Retained.Load(ctx, tenantID)
	if err != nil {
		return RetainedMessage{}, fmt.Errorf("tether/broker: read retained %q: %w", topicName, err)
	}

	i := slices.IndexFunc(msgs, func(m cluster.LogMessage) bool { return m.Topic == topicName })
	if i < 0 {
		return RetainedMessage{}, noRetained(topicName)
	}

	m := msgs[i]

	out := RetainedMessage{
		Topic:       topicName,
		QoS:         m.QoS,
		Payload:     m.Payload,
		ContentType: m.Props.ContentType,
	}

	if m.Props.PayloadFormat != nil {
		f := *m.Props.PayloadFormat
		out.PayloadFormat = &f
	}

	return out, nil
}

// SessionExpiryCap is the longest session expiry, in seconds, a client of a
// tenant with limits l is granted: the broker's MaxSessionExpiry, lowered by
// the tenant's MaxSessionExpiry when that is set.
func (b *Broker) SessionExpiryCap(l tenant.Limits) uint32 {
	return b.expiryCap(l)
}
