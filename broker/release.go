package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/subject"
	"github.com/muonoai/tether/tenant"
	"github.com/muonoai/tether/topic"
)

// releaseWait bounds each cell read and write of a release that has no
// deadline of its own.
const releaseWait = 30 * time.Second

// ReleasedRetained is one retained message, as ReleaseTenant hands it back
// and ImportRetained takes it: the topic as the tenant's clients see it.
type ReleasedRetained struct {
	Topic   string `json:"topic"`
	Payload []byte `json:"payload"`
	QoS     byte   `json:"qos"`
}

// Release is what ReleaseTenant took out of the cell.
type Release struct {
	// Sessions is how many of the tenant's sessions were deleted.
	Sessions int `json:"sessions"`

	// Retained are the tenant's retained messages that were deleted, sorted
	// by topic, for ImportRetained in the tenant's new cell. Topics under
	// $SYS are the broker's and are neither listed nor kept.
	Retained []ReleasedRetained `json:"retained"`

	// LogPurged reports that the tenant's queued QoS 1 and 2 messages were
	// purged from the cell's log (cluster mode only).
	LogPurged bool `json:"log_purged"`
}

// ReleaseTenant drops what tenant t left in this cell when it moved to
// another: it is the last step of a move, run on a node of the cell the
// tenant left, with t as the store has it now (its new cell).
//
// It refuses (tether.ErrConflict) without Deps.Placement, while the broker
// is not running, and for a tenant that lives in this cell: nothing here is
// dropped while the tenant may still use it. Then, in order:
//
//   - UpdateTenant(t), so every node of the cell disconnects the tenant's
//     clients with 0x9D server moved, and EnforcePlacement here, so this
//     node's are gone before anything is deleted;
//   - every session of the tenant is deleted with DeleteSession (in a cell,
//     every session in the cell's store, offline ones included, and a node
//     that still serves one is asked over the control bus): subscriptions,
//     queued messages, held wills and QoS 2 state go with them;
//   - every retained message of the tenant is read, then deleted with
//     DeleteRetained (whose empty publish reaches no subscriber, the
//     tenant's clients being gone);
//   - in a cell, the tenant's messages are purged from the log.
//
// It goes on past a failed step and returns what it did with the failures
// joined; running it again finishes the job. The retained messages are
// returned so ImportRetained can put them into the new cell: nothing else
// moves with a tenant, and its clients start fresh sessions there.
func (b *Broker) ReleaseTenant(ctx context.Context, t *tenant.Tenant) (*Release, error) {
	if t == nil || t.ID.IsNil() {
		return nil, fmt.Errorf("tether/broker: release tenant: %w: no tenant", tether.ErrInvalidInput)
	}

	if b.deps.Placement == nil {
		return nil, fmt.Errorf("tether/broker: release tenant: %w: placement is off, every tenant lives here", tether.ErrConflict)
	}

	if _, away := b.elsewhere(t); !away {
		return nil, fmt.Errorf("tether/broker: release tenant: %w: the tenant lives in this cell (%s)", tether.ErrConflict, b.deps.Placement.Cell)
	}

	srv := b.running()
	if srv == nil {
		return nil, fmt.Errorf("tether/broker: release tenant: %w: broker not running", tether.ErrConflict)
	}

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc

		ctx, cancel = context.WithTimeout(ctx, releaseWait)
		defer cancel()
	}

	tenantID := t.ID.String()
	log := b.log.With(slog.String("tenant", tenantID))

	b.UpdateTenant(t)
	b.EnforcePlacement(ctx, t)

	rel := &Release{Retained: []ReleasedRetained{}}

	var errs []error

	clientIDs, err := b.tenantSessions(ctx, tenantID)
	if err != nil {
		errs = append(errs, err)
	}

	for _, clientID := range clientIDs {
		switch derr := b.DeleteSession(tenantID, clientID); {
		case derr == nil:
			rel.Sessions++
		case errors.Is(derr, tether.ErrNotFound):
		default:
			errs = append(errs, derr)
		}
	}

	msgs, err := b.tenantRetained(ctx, tenantID)
	if err != nil {
		errs = append(errs, err)
	}

	for _, m := range msgs {
		switch derr := b.DeleteRetained(tenantID, m.Topic); {
		case derr == nil, errors.Is(derr, tether.ErrNotFound):
			rel.Retained = append(rel.Retained, m)
		default:
			errs = append(errs, derr)
		}
	}

	if b.cluster != nil {
		if perr := b.cluster.Log.PurgeTenant(ctx, tenantID); perr != nil {
			errs = append(errs, fmt.Errorf("tether/broker: purge the tenant's log: %w", perr))
		} else {
			rel.LogPurged = true
		}
	}

	err = errors.Join(errs...)

	log.Info("tether: tenant released from this cell", slog.Int("sessions", rel.Sessions),
		slog.Int("retained", len(rel.Retained)), slog.Bool("log_purged", rel.LogPurged), slog.Any("error", err))

	return rel, err
}

// tenantSessions returns the raw client IDs of every session of tenantID:
// mochi's on this node and, in a cell, every one in the cell's store.
func (b *Broker) tenantSessions(ctx context.Context, tenantID string) ([]string, error) {
	seen := make(map[string]struct{})
	prefix := tenantID + "/"

	if srv := b.running(); srv != nil {
		for nsID := range srv.Clients.GetAll() {
			if raw, ok := strings.CutPrefix(nsID, prefix); ok {
				seen[raw] = struct{}{}
			}
		}
	}

	var err error

	if b.cluster != nil {
		entries, lerr := b.cluster.Sessions.Entries(ctx, tenantID)
		if lerr != nil {
			err = fmt.Errorf("tether/broker: list the tenant's sessions in the cell: %w", lerr)
		}

		for _, e := range entries {
			seen[e.ClientID] = struct{}{}
		}
	}

	out := make([]string, 0, len(seen))
	for raw := range seen {
		out = append(out, raw)
	}

	slices.Sort(out)

	return out, err
}

// tenantRetained returns every retained message of tenantID but $SYS
// topics, sorted by topic: from the cell's store in a cell, else from mochi.
func (b *Broker) tenantRetained(ctx context.Context, tenantID string) ([]ReleasedRetained, error) {
	var out []ReleasedRetained

	if b.cluster != nil {
		msgs, err := b.cluster.Retained.Load(ctx, tenantID)
		if err != nil {
			return nil, fmt.Errorf("tether/broker: read the tenant's retained messages in the cell: %w", err)
		}

		for _, m := range msgs {
			if hasSysPrefix(m.Topic) || topic.Valid(m.Topic, false, subject.MaxTopicBytes) != nil {
				continue
			}

			out = append(out, ReleasedRetained{Topic: m.Topic, Payload: m.Payload, QoS: m.QoS})
		}
	} else if srv := b.running(); srv != nil {
		for name, pk := range srv.Topics.Retained.GetAll() {
			rel, ok := topic.Strip(tenantID, name)
			if !ok || hasSysPrefix(rel) || len(pk.Payload) == 0 {
				continue
			}

			out = append(out, ReleasedRetained{Topic: rel, Payload: slices.Clone(pk.Payload), QoS: pk.FixedHeader.Qos})
		}
	}

	slices.SortFunc(out, func(x, y ReleasedRetained) int { return strings.Compare(x.Topic, y.Topic) })

	return out, nil
}

// ImportRetained retains msgs on tenantID's topics in this cell, the other
// half of a move: what ReleaseTenant took from the old cell. A topic that
// already holds a retained message here is skipped, since a client of the
// tenant in this cell may have retained a newer one since the move. Each
// message is published through Publish, so its current subscribers receive
// it (QoS at most 1, as for any host publish). It returns how many it
// retained and the failures joined; a topic under $SYS or an invalid one is
// a failure. The tenant must live in this cell (tether.ErrConflict
// otherwise, and while the broker is not running).
func (b *Broker) ImportRetained(ctx context.Context, t *tenant.Tenant, msgs []ReleasedRetained) (int, error) {
	if t == nil || t.ID.IsNil() {
		return 0, fmt.Errorf("tether/broker: import retained: %w: no tenant", tether.ErrInvalidInput)
	}

	if home, away := b.elsewhere(t); away {
		return 0, fmt.Errorf("tether/broker: import retained: %w: the tenant lives in cell %s", tether.ErrConflict, home)
	}

	if b.running() == nil {
		return 0, fmt.Errorf("tether/broker: import retained: %w: broker not running", tether.ErrConflict)
	}

	tenantID := t.ID.String()

	held := make(map[string]struct{})
	for _, ri := range b.Retained(tenantID, "#") {
		held[ri.Topic] = struct{}{}
	}

	n := 0

	var errs []error

	for _, m := range msgs {
		if _, ok := held[m.Topic]; ok || len(m.Payload) == 0 {
			continue
		}

		if strings.HasPrefix(m.Topic, "$") && !hasSysPrefix(m.Topic) && b.hasRetained(tenantID, m.Topic) {
			continue
		}

		qos := min(m.QoS, 1)

		if err := b.Publish(ctx, tenantID, m.Topic, m.Payload, qos, true); err != nil {
			errs = append(errs, fmt.Errorf("topic %q: %w", m.Topic, err))

			continue
		}

		n++
	}

	return n, errors.Join(errs...)
}

// hasRetained reports whether tenantID's name holds a retained message, for
// a "$" topic, which "#" does not list.
func (b *Broker) hasRetained(tenantID, name string) bool {
	return len(b.Retained(tenantID, name)) > 0
}
