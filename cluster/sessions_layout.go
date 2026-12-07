package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// The split layout (Config.SplitSessions).
//
// A session's key ("<tenant>.<client>") holds who runs it: owner, epoch, the
// connection's details, its will and its expiry. Its state key, the same key
// with stateSuffix, holds what changes while it runs: subscriptions, cursor
// and QoS 2 bookkeeping. The flusher writes the state key about once a second
// per busy session, and the owned-sessions watch reads only two-token keys,
// so it never sees those writes.
//
// A state write is fenced on the session key: it carries the key's revision
// as the expected last sequence of the session key's subject, so it lands
// only while the key is still at the revision its writer holds. A node that
// lost the session can no longer write its state, just as it could not write
// the whole record before. Once a takeover's compare-and-set on the session
// key is acknowledged, every state write of the old owner that passed its
// fence is ahead of it in the stream, so a leader read of the state key after
// the takeover returns the final state.
//
// The record on the session key says which state belongs to it. StateRev 0 is
// the whole layout: the record holds its own state and any state key is
// ignored. StateRev above 0 is the split layout: a state carries the session
// key revision it was fenced on, and counts when that is at least StateRev;
// otherwise the session has a fresh state that starts at the record's own
// Cursor and DoneThrough. A takeover that resumes a session keeps StateRev,
// one that starts it fresh sets it past every revision the key had, and a
// whole write sets it to the revision its state was fenced on. Revisions,
// unlike epochs, never repeat when a key is gone and made again, so a state
// key left by an older session is never read as the current one.
//
// Every node reads both layouts. A node that writes the whole layout over a
// split record purges the state key after its write, so a state key exists
// only next to a split record.

// stateSuffix makes a session key into its state key: three tokens, where a
// session key always has two.
const stateSuffix = ".st"

// ownershipFilter matches every session key and no state key.
const ownershipFilter = "*.*"

// stateTTLSlack is how much longer a state key lives than its session key
// when both are given a TTL: the state key is written first, so without it
// the state could expire a moment before the record that points at it.
const stateTTLSlack = time.Second

// stateReadSlots bounds the state keys OwnedBy reads at once.
const stateReadSlots = 32

func stateKey(key string) string { return key + stateSuffix }

// stateRecord is the value of a state key.
type stateRecord struct {
	// Rev is the session key revision the write was fenced on.
	Rev           uint64               `json:"rev"`
	Subscriptions []SubRecord          `json:"subscriptions,omitempty"`
	Cursor        uint64               `json:"cursor,omitempty"`
	QoS2In        map[uint16]string    `json:"qos2_in,omitempty"`
	QoS2Out       map[uint16]OutRecord `json:"qos2_out,omitempty"`
	DoneThrough   uint64               `json:"done_through,omitempty"`
	Pending       []uint64             `json:"pending,omitempty"`
	QoS2Done      []uint64             `json:"qos2_done,omitempty"`
	Follow        *FollowRecord        `json:"follow,omitempty"`
}

// stateOf is rec's state. putState sets its Rev.
func stateOf(rec *SessionRecord) *stateRecord {
	return &stateRecord{
		Subscriptions: rec.Subscriptions,
		Cursor:        rec.Cursor,
		QoS2In:        rec.QoS2In,
		QoS2Out:       rec.QoS2Out,
		DoneThrough:   rec.DoneThrough,
		Pending:       rec.Pending,
		QoS2Done:      rec.QoS2Done,
		Follow:        rec.Follow,
	}
}

// ownershipOf is the split record of rec: rec without its state, apart from
// Cursor and DoneThrough (where a fresh session starts), with stateRev.
func ownershipOf(rec *SessionRecord, stateRev uint64) *SessionRecord {
	o := *rec
	o.Subscriptions = nil
	o.QoS2In = nil
	o.QoS2Out = nil
	o.Pending = nil
	o.QoS2Done = nil
	o.Follow = nil
	o.StateRev = stateRev

	return &o
}

// wholeOf is rec in the whole layout.
func wholeOf(rec *SessionRecord) *SessionRecord {
	if rec.StateRev == 0 {
		return rec
	}

	w := *rec
	w.StateRev = 0

	return &w
}

// merge is the session that the record own and the state st (nil when the
// state key holds none) describe together.
func merge(own *SessionRecord, st *stateRecord) *SessionRecord {
	if own.StateRev == 0 {
		return own
	}

	m := *own
	m.Subscriptions, m.QoS2In, m.QoS2Out, m.Pending, m.QoS2Done, m.Follow = nil, nil, nil, nil, nil, nil

	if st != nil && st.Rev >= own.StateRev {
		m.Subscriptions = st.Subscriptions
		m.Cursor = st.Cursor
		m.QoS2In = st.QoS2In
		m.QoS2Out = st.QoS2Out
		m.DoneThrough = st.DoneThrough
		m.Pending = st.Pending
		m.QoS2Done = st.QoS2Done
		m.Follow = st.Follow
	}

	return &m
}

// sameState reports whether a and b hold the same state: a takeover whose
// record carries the previous record's state resumed it.
func sameState(a, b *SessionRecord) bool {
	ja, erra := json.Marshal(stateOf(a))
	jb, errb := json.Marshal(stateOf(b))

	return erra == nil && errb == nil && bytes.Equal(ja, jb)
}

func decodeState(data []byte) (*stateRecord, error) {
	st := new(stateRecord)
	if err := json.Unmarshal(data, st); err != nil {
		return nil, fmt.Errorf("cluster: decode session state: %w", err)
	}

	return st, nil
}

// stateRead is a state key as the stream leader has it.
type stateRead struct {
	rev uint64 // the last message's sequence, 0 when the key has none
	st  *stateRecord
}

// readState reads key's state key from the stream leader. A missing key, a
// marker and an undecodable value read as no state.
func (s *Sessions) readState(ctx context.Context, h *sessionHandles, key string) (stateRead, error) {
	m, err := s.readMsg(ctx, h, stateKey(key))
	if err != nil {
		return stateRead{}, err
	}

	if m.state != stateLive {
		return stateRead{rev: m.rev}, nil
	}

	st, err := decodeState(m.data)
	if err != nil {
		s.c.logger.Warn("ignoring undecodable session state", "key", key, "error", err)

		return stateRead{rev: m.rev}, nil
	}

	return stateRead{rev: m.rev, st: st}, nil
}

// readSession reads key and, for a split record, its state, and returns the
// session they describe together. st is the state key as read (zero for a
// whole record or a key that is not live).
func (s *Sessions) readSession(ctx context.Context, h *sessionHandles, key string) (sessionRead, stateRead, error) {
	cur, err := s.read(ctx, h, key)
	if err != nil || cur.state != stateLive || cur.rec.StateRev == 0 {
		return cur, stateRead{}, err
	}

	st, err := s.readState(ctx, h, key)
	if err != nil {
		return sessionRead{}, stateRead{}, err
	}

	cur.rec = merge(cur.rec, st.st)

	return cur, st, nil
}

// putState writes st to key's state key, fenced on key being at revision
// fence, which it records as st's Rev. ttl above 0 makes the state key expire
// stateTTLSlack after it.
func (s *Sessions) putState(ctx context.Context, h *sessionHandles, key string, st *stateRecord, fence uint64, ttl time.Duration) error {
	st.Rev = fence

	data, err := json.Marshal(st)
	if err != nil {
		return fmt.Errorf("cluster: encode session state: %w", err)
	}

	if ttl > 0 {
		ttl += stateTTLSlack
	}

	return s.publishState(ctx, h, key, data, fence, ttl, nil)
}

// purgeState removes key's state key, fenced on key being at revision fence.
// The purge marker expires after the bucket's limit marker TTL.
func (s *Sessions) purgeState(ctx context.Context, h *sessionHandles, key string, fence uint64) error {
	hdr := nats.Header{}
	hdr.Set(kvOpHeader, kvOpPurge)
	hdr.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)

	return s.publishState(ctx, h, key, nil, fence, limitMarkerTTL, hdr)
}

func (s *Sessions) publishState(ctx context.Context, h *sessionHandles, key string, data []byte, fence uint64, ttl time.Duration, extra nats.Header) error {
	msg := nats.NewMsg(h.prefix + stateKey(key))
	msg.Data = data

	for k, v := range extra {
		msg.Header[k] = v
	}

	msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(fence, 10))
	msg.Header.Set(jetstream.ExpectedLastSubjSeqSubjHeader, h.prefix+key)

	if ttl > 0 {
		msg.Header.Set(jetstream.MsgTTLHeader, ttlHeader(ttl))
	}

	_, err := s.c.js.PublishMsg(ctx, msg)

	return err
}

// writeSplit stores rec in the split layout as a compare-and-set of key from
// revision expect: its state first, fenced on expect, then its record. ttl
// above 0 makes both expire.
func (s *Sessions) writeSplit(ctx context.Context, h *sessionHandles, key string, rec *SessionRecord, expect uint64, ttl time.Duration) (uint64, error) {
	if err := s.putState(ctx, h, key, stateOf(rec), expect, ttl); err != nil {
		return 0, err
	}

	return s.write(ctx, h, key, ownershipOf(rec, expect), expect, ttl)
}

// writeWhole stores rec in the whole layout as a compare-and-set of key from
// revision expect. When rec came from a split record, the state key it leaves
// behind is purged after the write.
func (s *Sessions) writeWhole(ctx context.Context, h *sessionHandles, key string, rec *SessionRecord, expect uint64, ttl time.Duration) (uint64, error) {
	rev, err := s.write(ctx, h, key, wholeOf(rec), expect, ttl)
	if err == nil && rec.StateRev > 0 {
		s.dropState(ctx, h, key, rev)
	}

	return rev, err
}

// dropState purges the state key a whole record no longer reads. A failure
// only leaves a state key nothing reads, so it is logged, not returned.
func (s *Sessions) dropState(ctx context.Context, h *sessionHandles, key string, fence uint64) {
	if err := s.purgeState(ctx, h, key, fence); err != nil {
		s.c.logger.Warn("could not purge the state of a session written whole", "key", key, "error", err)
	}
}

// readStates fills in the state of every split record in entries, reading
// the state keys from the stream leader, stateReadSlots at a time.
func (s *Sessions) readStates(ctx context.Context, h *sessionHandles, op string, entries []SessionEntry) error {
	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		first error
		slots = make(chan struct{}, stateReadSlots)
	)

	for i := range entries {
		e := &entries[i]
		if e.Record.StateRev == 0 {
			continue
		}

		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()

			return s.wrapErr(op, ctx.Err())
		}

		wg.Go(func() {
			defer func() { <-slots }()

			key, err := sessionKey(e.Tenant, e.ClientID)
			if err == nil {
				var st stateRead

				if st, err = s.readState(ctx, h, key); err == nil {
					e.Record = merge(e.Record, st.st)

					return
				}
			}

			mu.Lock()
			if first == nil {
				first = err
			}
			mu.Unlock()
		})
	}

	wg.Wait()

	return first
}
