package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/subject"
)

const (
	// opTimeout bounds a session operation whose context has no deadline.
	opTimeout = 10 * time.Second

	// kvOpHeader is the header nats.go puts on KV deletes and purges.
	kvOpHeader = "KV-Operation"
	kvOpDel    = "DEL"
	kvOpPurge  = "PURGE"
)

// SessionRecord is one MQTT session as the cell stores it: the value of one key
// in the sessions bucket. Owner and Epoch say who runs the session; the rest is
// what a node needs to resume it.
type SessionRecord struct {
	// Owner is the ID of the node that runs the session.
	Owner string `json:"owner"`
	// Epoch counts the takeovers of the session. Acquire raises it by one.
	Epoch uint64 `json:"epoch"`
	// Clean is the clean start flag of the connection that created the record.
	Clean bool `json:"clean,omitempty"`
	// ProtocolVersion is the MQTT protocol level of the last connection.
	ProtocolVersion byte `json:"protocol_version,omitempty"`
	// Username and DeviceID identify who connected.
	Username string `json:"username,omitempty"`
	DeviceID string `json:"device_id,omitempty"`
	// ExpirySeconds is the session expiry interval.
	ExpirySeconds uint32 `json:"expiry_seconds,omitempty"`
	// Subscriptions is the session's subscriptions.
	Subscriptions []SubRecord `json:"subscriptions,omitempty"`
	// Cursor is the log sequence the session has delivered up to.
	Cursor uint64 `json:"cursor,omitempty"`
	// Will is the pending will message, nil when none.
	Will *WillRecord `json:"will,omitempty"`
	// QoS2In maps the packet IDs of inbound QoS 2 publishes that are half
	// way through to the log subject they were stored under.
	QoS2In map[uint16]string `json:"qos2_in,omitempty"`
	// QoS2Out maps the packet IDs of outbound QoS 2 deliveries to their state.
	QoS2Out map[uint16]OutRecord `json:"qos2_out,omitempty"`
	// DoneThrough is the log sequence up to which every message of the
	// tenant has been dealt with for the session except those in Pending:
	// delivered and acknowledged, or not matching. Cursor is at most it.
	DoneThrough uint64 `json:"done_through,omitempty"`
	// Pending lists the log sequences of the outbound QoS 1 and 2
	// deliveries in flight (bounded by the client's inflight window).
	Pending []uint64 `json:"pending,omitempty"`
	// QoS2Done lists the log sequences above DoneThrough of outbound QoS 2
	// deliveries the client has completed, so a node that resumes the session
	// does not send them again. Their packet IDs may be in use again already.
	QoS2Done []uint64 `json:"qos2_done,omitempty"`
	// DisconnectedAt is when the session lost its connection, zero while
	// connected.
	DisconnectedAt time.Time `json:"disconnected_at,omitzero"`
	// StateRev is 0 for a record that holds its own state (the whole
	// layout). Above 0 the record is split: its state is on the session's
	// state key when that state was fenced on a revision of the key at
	// least StateRev, and is fresh, starting at Cursor and DoneThrough,
	// otherwise (sessions_layout.go). Records Sessions returns carry their
	// state either way; keep StateRev as it came when writing one back.
	StateRev uint64 `json:"state_rev,omitempty"`
	// Follow, when set, says the session kept up with its tenant's log on
	// another node's watch: its cursor is at least that node's checkpoint for
	// its tenant from generation Follow.Gen on, while the record is still at
	// Follow.Epoch (checkpoints.go). Resolve folds the checkpoint in. Cursor
	// still counts on its own, and the owner writes it every 10 minutes, so a
	// reader that cannot resolve the checkpoint only replays more.
	Follow *FollowRecord `json:"follow,omitempty"`
	// Moved marks a forward record: the session is moving from the old
	// bucket to its shard (sessions_shards.go), and Owner and Epoch are the
	// node moving it and the epoch it will have there. Only the old bucket
	// holds one. Sessions never returns a record with Moved set.
	Moved bool `json:"moved,omitempty"`
}

// SubRecord is one subscription of a session.
type SubRecord struct {
	Filter            string `json:"filter"`
	QoS               byte   `json:"qos"`
	NoLocal           bool   `json:"no_local,omitempty"`
	RetainAsPublished bool   `json:"retain_as_published,omitempty"`
	RetainHandling    byte   `json:"retain_handling,omitempty"`
	// Identifier is the MQTT 5 subscription identifier, 0 for none.
	Identifier int `json:"identifier,omitempty"`
}

// WillRecord is a stored will message.
type WillRecord struct {
	Topic   string `json:"topic"`
	Payload []byte `json:"payload,omitempty"`
	QoS     byte   `json:"qos,omitempty"`
	Retain  bool   `json:"retain,omitempty"`
	// DelaySeconds is the will delay interval.
	DelaySeconds uint32 `json:"delay_seconds,omitempty"`
	Props        Props  `json:"props,omitzero"`
}

// OutRecord is the state of one outbound QoS 2 delivery: the log sequence of
// the message and where the handshake stands.
//
// A shared subscription's QoS 2 delivery has Seq 0 (the session's cursor
// plays no part in it) and its message's log sequence in Shared, so a resume
// sends that message again under the same packet ID (or its PUBREL) and no
// other member of the group ever gets it [MQTT-4.8.2-4], [MQTT-4.8.2-5].
type OutRecord struct {
	Seq    uint64 `json:"seq"`
	State  byte   `json:"state"`
	Shared uint64 `json:"shared,omitempty"`
}

// Sessions stores MQTT sessions in the sessions bucket, one key per session,
// and every write is a compare-and-set on the key's revision. In the split
// layout (Config.SplitSessions, sessions_layout.go) a session's state lives
// on a second key next to it, whose writes are fenced on the session key's
// revision instead; a revision Sessions takes or returns is always the
// session key's. With a sharded bucket (Config.SessionShards,
// sessions_shards.go) a session lives in one of several buckets, and a
// revision also names its bucket in its top bits: treat revisions as opaque.
//
// A write that loses returns an error wrapping ErrLostCAS. The caller decides
// what that means: for a node it usually means another node took the session
// over. Sessions never retries a lost compare-and-set on its own, with one
// exception named on Acquire.
//
// A node has at most one write outstanding per key. JetStream refuses an
// expected-sequence write on a subject that has another write in flight, even
// when the expected value is right, so Sessions serializes the writes of one
// key with a per-key lock. Different keys run in parallel.
//
// A write whose context ends gives the key's lock back without knowing
// whether its publish landed: the publish may still be in flight and commit
// later, moving the revision. The next write of the key then loses its CAS to
// the caller's own earlier write. A caller that treats a lost CAS as a
// takeover should read the key first (Get) and look at Owner and Epoch.
//
// Reads go to the stream leader, so a node sees its own writes.
//
// It is safe for concurrent use.
type Sessions struct {
	c      *Conn
	cfg    Config
	bucket string
	h      atomic.Pointer[sessionHandles]

	// shards is the cell's sharded layout once this node has seen it, nil
	// before (sessions_shards.go). smu orders adopting it against WatchOwned
	// registering in regs.
	shards atomic.Pointer[shardSet]
	smu    sync.Mutex
	regs   []*ownedReg

	keys keyedMutex

	// split is Config.SplitSessions: write the split layout while the gate
	// allows it (splitNow).
	split bool

	// gate is the Members whose allRead the split layout waits for, and
	// whose shard reports a sharded layout waits for, nil for none
	// (GateSplit).
	gate atomic.Pointer[Members]

	wmu      sync.Mutex
	watchers []*ownedWatch

	// afterRead, when set by a test, runs after the first read of an Acquire.
	afterRead func()

	// onLostCAS is the OnLostCAS observer, nil for none.
	onLostCAS atomic.Pointer[func()]
}

// OnLostCAS makes fn observe every write that loses its compare-and-set:
// Acquire, Update, Expire and Delete call it once for each losing write
// before they return or retry, an Acquire's own retry included. fn must be
// quick and safe for concurrent use; it is for metrics. nil removes it.
func (s *Sessions) OnLostCAS(fn func()) {
	if fn == nil {
		s.onLostCAS.Store(nil)

		return
	}

	s.onLostCAS.Store(&fn)
}

// sessionHandles is what Sessions looks up once per process, per bucket.
type sessionHandles struct {
	loc    int // 0 for the old bucket, 1 + i for shard i (tagRev)
	kv     jetstream.KeyValue
	prefix string // "$KV.<bucket>.", the subject of a key's messages
	getMsg string // the stream's MSG.GET API subject
}

// NewSessions returns the session store of the cell cfg describes, over c. The
// bucket must exist: call Provision first.
func NewSessions(c *Conn, cfg Config) *Sessions {
	return &Sessions{c: c, cfg: cfg, bucket: cfg.SessionsBucket(), split: cfg.SplitSessions}
}

// GateSplit makes the split layout (Config.SplitSessions) wait for m: a
// write goes out split only while m is running, not fenced, and every peer
// it has not declared dead says in its heartbeat that it reads the split
// layout. Otherwise it goes out whole, which every release reads. The broker
// calls it with the cell's Members. Without a gate the split layout follows
// Config.SplitSessions alone. Each write decides once, as it starts.
//
// m gates a sharded bucket too (Config.SessionShards): the layout is written
// only while every live node lists capSessionShards, this node reports the
// layout in m's heartbeats once it has seen it, and a session goes into a
// shard only once every live node reports it (sessions_shards.go). Without a
// gate those wait for nothing.
func (s *Sessions) GateSplit(m *Members) {
	s.gate.Store(m)
}

// splitNow is whether a write that starts now goes out in the split layout.
func (s *Sessions) splitNow() bool {
	if !s.split {
		return false
	}

	m := s.gate.Load()

	return m == nil || m.allRead()
}

// handles returns the handles of the old bucket, Config.SessionsBucket.
func (s *Sessions) handles(ctx context.Context) (*sessionHandles, error) {
	if h := s.h.Load(); h != nil {
		return h, nil
	}

	h, err := s.open(ctx, s.bucket, 0)
	if err != nil {
		return nil, err
	}

	s.h.CompareAndSwap(nil, h)

	return s.h.Load(), nil
}

// open looks up bucket, which is at loc.
func (s *Sessions) open(ctx context.Context, bucket string, loc int) (*sessionHandles, error) {
	// Opening the bucket reads its stream's info, which goes unanswered
	// while the stream elects a leader: sent again (retryUnanswered).
	var kv jetstream.KeyValue

	err := retryUnanswered(ctx, func(actx context.Context) error {
		var oerr error

		kv, oerr = s.c.js.KeyValue(actx, bucket)

		return oerr
	})
	if err != nil {
		return nil, s.wrapErr("open sessions bucket "+bucket, err)
	}

	return &sessionHandles{
		loc:    loc,
		kv:     kv,
		prefix: "$KV." + bucket + ".",
		getMsg: "$JS.API.STREAM.MSG.GET.KV_" + bucket,
	}, nil
}

// sessionKey checks the tenant and client ID and returns the bucket key. It
// never returns "".
func sessionKey(tenant, clientID string) (string, error) {
	if err := subject.CheckClientID(clientID); err != nil {
		return "", fmt.Errorf("cluster: session key: %w", err)
	}

	key := subject.SessionKey(tenant, clientID)
	if key == "" {
		return "", fmt.Errorf("cluster: session key: empty tenant: %w", tether.ErrInvalidInput)
	}

	return key, nil
}

// splitSessionKey is the inverse of sessionKey.
func splitSessionKey(key string) (tenant, clientID string, err error) {
	t, c, ok := strings.Cut(key, ".")
	if !ok {
		return "", "", fmt.Errorf("cluster: session key %q has no separator: %w", key, tether.ErrInvalidInput)
	}

	if tenant, err = subject.DecodeLevel(t); err != nil {
		return "", "", fmt.Errorf("cluster: session key %q: %w", key, err)
	}

	if clientID, err = subject.DecodeLevel(c); err != nil {
		return "", "", fmt.Errorf("cluster: session key %q: %w", key, err)
	}

	return tenant, clientID, nil
}

func (s *Sessions) wrapErr(op string, err error) error {
	switch {
	case isLostCAS(err):
		if fn := s.onLostCAS.Load(); fn != nil {
			(*fn)()
		}

		return fmt.Errorf("cluster: %s: %w: %w", op, ErrLostCAS, err)
	case isTooLarge(err):
		return wrapTooLarge(op, err)
	case isUnavailable(err):
		return fmt.Errorf("cluster: %s: %w: %w", op, ErrUnavailable, err)
	default:
		return fmt.Errorf("cluster: %s: %w", op, err)
	}
}

// opContext gives ctx the default deadline when it has none.
func opContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, opTimeout)
}

type sessionState int

const (
	// stateAbsent means the key has no message at all: a create takes
	// revision 0.
	stateAbsent sessionState = iota
	// stateMarker means the key's last message is a limit marker or a purge or
	// delete marker. The key reads as absent, but a write has to name the
	// marker's revision until the marker itself expires.
	stateMarker
	// stateLive means the key holds a session.
	stateLive
)

type sessionRead struct {
	state sessionState
	rev   uint64 // the last message's sequence, 0 when absent
	rec   *SessionRecord
}

// msgGetRequest and msgGetResponse are the JetStream API's non-direct "get
// message" exchange. The stream leader answers it, where a direct get may come
// from a replica that has not applied the latest write yet.
type msgGetRequest struct {
	LastBySubject string `json:"last_by_subj"`
}

type msgGetResponse struct {
	Error   *jetstream.APIError `json:"error"`
	Message *struct {
		Subject  string `json:"subject"`
		Sequence uint64 `json:"seq"`
		Data     []byte `json:"data"`
		Headers  []byte `json:"hdrs"`
	} `json:"message"`
}

// msgRead is the last message of one key as the stream leader has it.
type msgRead struct {
	state sessionState
	rev   uint64
	data  []byte // the value, when state is stateLive
}

// read returns the record on key from the stream leader. A split record comes
// without its state: readSession adds it.
func (s *Sessions) read(ctx context.Context, h *sessionHandles, key string) (sessionRead, error) {
	m, err := s.readMsg(ctx, h, key)
	if err != nil || m.state != stateLive {
		return sessionRead{state: m.state, rev: m.rev}, err
	}

	rec, err := decodeSession(m.data)
	if err != nil {
		return sessionRead{}, err
	}

	return sessionRead{state: stateLive, rev: m.rev, rec: rec}, nil
}

// readMsg returns the last message of key from the stream leader.
func (s *Sessions) readMsg(ctx context.Context, h *sessionHandles, key string) (msgRead, error) {
	body, err := json.Marshal(msgGetRequest{LastBySubject: h.prefix + key})
	if err != nil {
		return msgRead{}, fmt.Errorf("cluster: read session: %w", err)
	}

	reply, err := s.c.nc.RequestWithContext(ctx, h.getMsg, body)
	if err != nil {
		return msgRead{}, s.wrapErr("read session", err)
	}

	var resp msgGetResponse
	if err = json.Unmarshal(reply.Data, &resp); err != nil {
		return msgRead{}, fmt.Errorf("cluster: read session: bad reply: %w", err)
	}

	if resp.Error != nil {
		if resp.Error.ErrorCode == jetstream.JSErrCodeMessageNotFound {
			return msgRead{state: stateAbsent}, nil
		}

		return msgRead{}, s.wrapErr("read session", resp.Error)
	}

	if resp.Message == nil {
		return msgRead{}, errors.New("cluster: read session: empty reply")
	}

	m := resp.Message

	var hdr nats.Header

	if len(m.Headers) > 0 {
		if hdr, err = nats.DecodeHeadersMsg(m.Headers); err != nil {
			return msgRead{}, fmt.Errorf("cluster: read session: bad headers: %w", err)
		}
	}

	if isMarker(hdr) {
		return msgRead{state: stateMarker, rev: m.Sequence}, nil
	}

	return msgRead{state: stateLive, rev: m.Sequence, data: m.Data}, nil
}

// isMarker reports whether a message's headers mark a delete, a purge or a
// limit marker.
func isMarker(h nats.Header) bool {
	if len(h) == 0 {
		return false
	}

	if op := h.Get(kvOpHeader); op == kvOpDel || op == kvOpPurge {
		return true
	}

	return h.Get(jetstream.MarkerReasonHeader) != ""
}

func decodeSession(data []byte) (*SessionRecord, error) {
	rec := new(SessionRecord)
	if err := json.Unmarshal(data, rec); err != nil {
		return nil, fmt.Errorf("cluster: decode session record: %w", err)
	}

	return rec, nil
}

// publish writes one message to key's subject as a compare-and-set against
// expect (0 for a create).
func (s *Sessions) publish(ctx context.Context, h *sessionHandles, key string, data []byte, expect uint64, ttl time.Duration, extra nats.Header) (uint64, error) {
	msg := nats.NewMsg(h.prefix + key)
	msg.Data = data

	for k, v := range extra {
		msg.Header[k] = v
	}

	msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(expect, 10))

	if ttl > 0 {
		msg.Header.Set(jetstream.MsgTTLHeader, ttlHeader(ttl))
	}

	ack, err := s.c.js.PublishMsg(ctx, msg)
	if err != nil {
		return 0, err
	}

	return ack.Sequence, nil
}

// ttlHeader formats a Nats-TTL value: whole seconds, rounded up, at least one.
// The server refuses anything under a second.
func ttlHeader(ttl time.Duration) string {
	secs := max(1, int64((ttl+time.Second-1)/time.Second))

	return strconv.FormatInt(secs, 10) + "s"
}

// write stores rec on key as a compare-and-set and tells the watchers about it.
func (s *Sessions) write(ctx context.Context, h *sessionHandles, key string, rec *SessionRecord, expect uint64, ttl time.Duration) (uint64, error) {
	data, err := json.Marshal(rec)
	if err != nil {
		return 0, fmt.Errorf("cluster: encode session record: %w", err)
	}

	ws := s.watcherSnapshot(h.loc)
	for _, w := range ws {
		w.begin(key)
	}

	rev, err := s.publish(ctx, h, key, data, expect, ttl, nil)

	for _, w := range ws {
		w.end(key, rev, rec, false, err == nil)
	}

	return rev, err
}

// Acquire takes the session over for nodeID. It reads the key, then
// compare-and-sets the record it read with Owner = nodeID and the epoch raised
// by one. An absent key is created, at epoch 1.
//
// It returns the record as it was before the takeover (subscriptions, cursor,
// will, QoS 2 state) with the new owner and epoch, the key's new revision, and
// whether a session existed. A key that holds only a limit marker, left by an
// expired session, counts as absent; the create names the marker's revision,
// because JetStream refuses revision 0 while a marker lives.
//
// If the write loses, Acquire returns ErrLostCAS: another writer got in
// between the read and the write. The one exception is a create that loses
// against a key that was read as absent or as a marker, and that reads as
// absent or as a different marker afterwards. The first read was stale about an
// expiring marker, so Acquire tries once more.
func (s *Sessions) Acquire(ctx context.Context, tenant, clientID, nodeID string) (rec *SessionRecord, rev uint64, existed bool, err error) {
	rec, prev, rev, err := s.AcquireWith(ctx, tenant, clientID, nodeID, func(prev *SessionRecord) *SessionRecord {
		if prev == nil {
			return new(SessionRecord)
		}

		c := *prev

		return &c
	})

	return rec, rev, prev != nil, err
}

// AcquireWith is Acquire where build decides what the takeover stores. build
// gets the session as it was (nil when none existed) and returns the record to
// write; AcquireWith then sets its Owner to nodeID and its Epoch to one above
// the previous record's (1 for a new session). build must not change prev, and
// it may run twice (see Acquire for the one retry).
//
// It returns the record it stored, the previous one (nil when no session
// existed) and the key's new revision.
func (s *Sessions) AcquireWith(ctx context.Context, tenant, clientID, nodeID string,
	build func(prev *SessionRecord) *SessionRecord,
) (rec, prev *SessionRecord, rev uint64, err error) {
	key, err := sessionKey(tenant, clientID)
	if err != nil {
		return nil, nil, 0, err
	}

	if nodeID == "" || build == nil {
		return nil, nil, 0, fmt.Errorf("cluster: acquire session: needs a node id and a builder: %w", tether.ErrInvalidInput)
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	unlock, err := s.keys.lock(ctx, key)
	if err != nil {
		return nil, nil, 0, s.wrapErr("acquire session", err)
	}
	defer unlock()

	var (
		firstRev uint64
		firstErr error
	)

	for attempt := 0; ; {
		h, cur, st, rerr := s.find(ctx, key, true)
		if rerr != nil {
			return nil, nil, 0, rerr
		}

		ss := s.shards.Load()

		// A new session goes into a shard only once no node creates one in
		// the old bucket any more.
		if ss != nil && h.loc > 0 && cur.state != stateLive && !s.allSee(ss) {
			if werr := s.waitAllSee(ctx, ss); werr != nil {
				return nil, nil, 0, werr
			}

			continue
		}

		if attempt == 0 && s.afterRead != nil {
			s.afterRead()
		}

		if attempt > 0 && (cur.state == stateLive || cur.rev == firstRev) {
			return nil, nil, 0, firstErr
		}

		attempt++

		if ss != nil && h.loc == 0 && cur.state == stateLive && s.allSee(ss) {
			moved, from, movedRev, merr := s.move(ctx, h, key, nodeID, cur, st, build)
			if merr != nil {
				return nil, nil, 0, s.wrapErr("acquire session", merr)
			}

			return moved, from, tagRev(1+shardOf(key, ss.n), movedRev), nil
		}

		split := s.splitNow()

		next, newRev, werr := s.takeOver(ctx, h, key, nodeID, cur, split, build)
		if werr == nil {
			if cur.state != stateLive {
				return next, nil, tagRev(h.loc, newRev), nil
			}

			prev = cur.rec

			switch {
			case cur.rec.StateRev == 0:
			case !split:
				next, prev, newRev = s.finalWhole(ctx, h, key, nodeID, cur, st, next, newRev, build)
			case next.StateRev == cur.rec.StateRev:
				next, prev = s.finalState(ctx, h, key, nodeID, cur, st, next, build)
			}

			return next, prev, tagRev(h.loc, newRev), nil
		}

		if !isLostCAS(werr) || cur.state == stateLive || attempt > 1 {
			return nil, nil, 0, s.wrapErr("acquire session", werr)
		}

		firstRev, firstErr = cur.rev, s.wrapErr("acquire session", werr)
	}
}

// built is build(prev) with Owner nodeID and the epoch one above prev's.
func built(build func(*SessionRecord) *SessionRecord, prev *SessionRecord, nodeID string) *SessionRecord {
	var epoch uint64
	if prev != nil {
		epoch = prev.Epoch
	}

	next := build(prev)
	if next == nil {
		next = new(SessionRecord)
	}

	next.Owner = nodeID
	next.Epoch = epoch + 1

	return next
}

// takeOver is one compare-and-set of an acquire, from the session cur read.
// It returns the record it stored, with its StateRev, and the new revision.
//
// In the whole layout the record holds its state, and a state key the
// previous split record had is left to finalWhole. In the split layout
// only the record is written: a takeover that keeps the previous state keeps
// its StateRev (the state key stays where it is). A whole record resumed into
// the split layout has its state copied to the state key first, fenced on
// cur. One that starts fresh sets StateRev past every revision the key had,
// and past the state key's own Rev, read first, when the key has no message
// at all: a state key can outlive its record and that record's marker when a
// purge of it failed.
func (s *Sessions) takeOver(ctx context.Context, h *sessionHandles, key, nodeID string, cur sessionRead, split bool,
	build func(*SessionRecord) *SessionRecord,
) (*SessionRecord, uint64, error) {
	next := built(build, cur.rec, nodeID)

	if !split {
		next.StateRev = 0

		rev, err := s.write(ctx, h, key, next, cur.rev, 0)

		return next, rev, err
	}

	switch {
	case cur.state == stateLive && sameState(next, cur.rec):
		next.StateRev = cur.rec.StateRev

		if next.StateRev == 0 {
			if err := s.putState(ctx, h, key, stateOf(cur.rec), cur.rev, 0); err != nil {
				return nil, 0, err
			}

			next.StateRev = cur.rev
		}
	case cur.state != stateAbsent:
		// Every state ever written was fenced on a revision the key had,
		// and cur.rev is its last.
		next.StateRev = cur.rev + 1
	default:
		left, err := s.readState(ctx, h, key)
		if err != nil {
			return nil, 0, err
		}

		next.StateRev = cur.rev + 1
		if left.st != nil {
			next.StateRev = max(next.StateRev, left.st.Rev+1)
		}
	}

	rev, err := s.write(ctx, h, key, ownershipOf(next, next.StateRev), cur.rev, 0)

	return next, rev, err
}

// finalState runs after a split takeover that kept the previous state. The
// previous owner's state writes are fenced on the revision this takeover
// replaced, so any that landed between the first read and the takeover are
// in the stream now and none can land after: the state is read again, and
// when it moved, build runs again on it. A read that keeps failing leaves
// the record as first built, logged at Warn.
func (s *Sessions) finalState(ctx context.Context, h *sessionHandles, key, nodeID string, cur sessionRead, first stateRead,
	next *SessionRecord, build func(*SessionRecord) *SessionRecord,
) (rec, prev *SessionRecord) {
	st, err := s.readState(ctx, h, key)
	if err != nil {
		s.c.logger.Warn("could not read a taken-over session's state again; it may miss the last write of its previous owner",
			"key", key, "error", err)

		return next, cur.rec
	}

	if st.rev == first.rev {
		return next, cur.rec
	}

	prev = merge(ownershipOf(cur.rec, cur.rec.StateRev), st.st)

	again := built(build, prev, nodeID)
	again.StateRev = next.StateRev

	return again, prev
}

// finalWhole runs after a whole-layout takeover of a split record, the
// takeover at revision rev. The previous owner's state writes do not move the
// record, so the compare-and-set could not see one that landed after the
// first read; none can land now that the record moved. The state is read
// again, and when it moved, build runs again on it and the record is written
// again on top of the takeover. Then the state key is purged.
//
// A read that keeps failing leaves the record as first built, logged at Warn,
// and so does a second write that loses: whoever moved the key since owns the
// session and its state key.
func (s *Sessions) finalWhole(ctx context.Context, h *sessionHandles, key, nodeID string, cur sessionRead, first stateRead,
	next *SessionRecord, rev uint64, build func(*SessionRecord) *SessionRecord,
) (rec, prev *SessionRecord, newRev uint64) {
	prev = cur.rec

	st, err := s.readState(ctx, h, key)

	switch {
	case err != nil:
		s.c.logger.Warn("could not read a taken-over session's state again; it may miss the last write of its previous owner",
			"key", key, "error", err)
	case st.rev != first.rev:
		moved := merge(ownershipOf(cur.rec, cur.rec.StateRev), st.st)

		again := built(build, moved, nodeID)
		again.StateRev = 0

		stored, werr := s.write(ctx, h, key, again, rev, 0)
		if werr != nil {
			s.c.logger.Warn("could not store the last state write of a taken-over session's previous owner",
				"key", key, "error", werr)

			return next, prev, rev
		}

		next, prev, rev = again, moved, stored
	}

	s.dropState(ctx, h, key, rev)

	return next, prev, rev
}

// Update stores rec on the session's key if the key is still at revision rev,
// and returns the new revision. Losing returns an error wrapping ErrLostCAS.
// The write carries no expiry: it clears any expiry an earlier Expire set.
// In the split layout it writes the state key too, state first.
//
// Update, UpdateState and Expire set rec.StateRev, when they succeed, to the
// layout they stored: 0 for whole, above 0 for split. The gate (GateSplit)
// can change the layout from one write to the next, so pass the record back
// with that StateRev on the session's next write: UpdateState writes only the
// state key when it says split, and a state key under a whole record is
// never read.
func (s *Sessions) Update(ctx context.Context, tenant, clientID string, rev uint64, rec *SessionRecord) (uint64, error) {
	return s.cas(ctx, "update session", tenant, clientID, rev, rec, 0, false)
}

// UpdateState is Update for a write that changes only the session's state
// (subscriptions, cursor, QoS 2 bookkeeping), not who runs it, its will or
// its expiry. In the split layout it writes the state key alone, fenced on
// the session's key being at revision rev, and returns rev: the session's key
// does not move, so the owned-sessions watch of every node skips it. A fence
// that fails returns an error wrapping ErrLostCAS, as a lost Update does. In
// the whole layout, or for a record still in it (StateRev 0), it is Update.
// See Update for the StateRev it sets.
//
// The caller vouches that rec's other fields are what the key holds at rev,
// and that the key at rev carries no expiry: UpdateState leaves an expiry an
// earlier Expire set in place.
func (s *Sessions) UpdateState(ctx context.Context, tenant, clientID string, rev uint64, rec *SessionRecord) (uint64, error) {
	return s.cas(ctx, "update session state", tenant, clientID, rev, rec, 0, true)
}

// Expire stores rec on the session's key like Update, and makes the key expire
// after ttl. ttl is rounded up to whole seconds, one second at least. When it
// runs out, JetStream replaces the record with a limit marker and every watcher
// sees the key disappear. A later Update or Acquire cancels the expiry.
func (s *Sessions) Expire(ctx context.Context, tenant, clientID string, rev uint64, rec *SessionRecord, ttl time.Duration) (uint64, error) {
	if ttl <= 0 {
		return 0, fmt.Errorf("cluster: expire session: ttl %s: %w", ttl, tether.ErrInvalidInput)
	}

	return s.cas(ctx, "expire session", tenant, clientID, rev, rec, ttl, false)
}

// cas writes rec as a compare-and-set from rev, in the layout splitNow
// picks as it starts, and sets rec.StateRev to that layout when it succeeds.
// stateOnly writes only the state of a split record (UpdateState).
func (s *Sessions) cas(ctx context.Context, op, tenant, clientID string, rev uint64, rec *SessionRecord, ttl time.Duration,
	stateOnly bool,
) (uint64, error) {
	key, err := sessionKey(tenant, clientID)
	if err != nil {
		return 0, err
	}

	loc, raw := untagRev(rev)

	if rec == nil || raw == 0 {
		return 0, fmt.Errorf("cluster: %s: needs a record and a revision: %w", op, tether.ErrInvalidInput)
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	h, err := s.handlesAt(ctx, loc)
	if err != nil {
		return 0, err
	}

	unlock, err := s.keys.lock(ctx, key)
	if err != nil {
		return 0, s.wrapErr(op, err)
	}
	defer unlock()

	var newRev uint64

	stateRev := rec.StateRev

	switch {
	case !s.splitNow():
		newRev, err = s.writeWhole(ctx, h, key, rec, raw, ttl)
		stateRev = 0
	case stateOnly && rec.StateRev > 0:
		newRev, err = raw, s.putState(ctx, h, key, stateOf(rec), raw, 0)
	default:
		newRev, err = s.writeSplit(ctx, h, key, rec, raw, ttl)
		stateRev = raw
	}

	if err != nil {
		return 0, s.wrapErr(op, err)
	}

	rec.StateRev = stateRev

	return tagRev(loc, newRev), nil
}

// Delete removes the session's key if it is still at revision rev. It leaves a
// purge marker that expires after the bucket's limit marker TTL. It reads the
// key first: a split record's state key is purged before it, fenced on rev,
// whatever this node's layout.
func (s *Sessions) Delete(ctx context.Context, tenant, clientID string, rev uint64) error {
	key, err := sessionKey(tenant, clientID)
	if err != nil {
		return err
	}

	loc, raw := untagRev(rev)
	if raw == 0 {
		return fmt.Errorf("cluster: delete session: needs a revision: %w", tether.ErrInvalidInput)
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	h, err := s.handlesAt(ctx, loc)
	if err != nil {
		return err
	}

	unlock, err := s.keys.lock(ctx, key)
	if err != nil {
		return s.wrapErr("delete session", err)
	}
	defer unlock()

	if err = s.remove(ctx, h, key, raw); err != nil {
		return s.wrapErr("delete session", err)
	}

	return nil
}

// remove is Delete of key at revision rev in the bucket of h, for a caller
// that holds key's lock. Its errors are not wrapped.
func (s *Sessions) remove(ctx context.Context, h *sessionHandles, key string, rev uint64) error {
	if err := s.deleteState(ctx, h, key, rev); err != nil {
		return err
	}

	ws := s.watcherSnapshot(h.loc)
	for _, w := range ws {
		w.begin(key)
	}

	hdr := nats.Header{}
	hdr.Set(kvOpHeader, kvOpPurge)
	hdr.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)

	markerRev, err := s.publish(ctx, h, key, nil, rev, limitMarkerTTL, hdr)

	for _, w := range ws {
		w.end(key, markerRev, nil, true, err == nil)
	}

	return err
}

// deleteState purges the state key of a split record at revision rev, before
// Delete purges the record. A failed purge is returned unwrapped. A key at another revision is left to fail
// Delete's purge as a lost CAS, and one whose record does not decode is
// deleted as it is.
func (s *Sessions) deleteState(ctx context.Context, h *sessionHandles, key string, rev uint64) error {
	m, err := s.readMsg(ctx, h, key)
	if err != nil {
		return err
	}

	if m.state != stateLive || m.rev != rev {
		return nil
	}

	rec, derr := decodeSession(m.data)
	if derr != nil || rec.StateRev == 0 {
		return nil
	}

	return s.purgeState(ctx, h, key, rev)
}

// Get returns the session on a key, with its state in either layout, and the
// key's revision. A missing or expired session returns an error wrapping
// tether.ErrNotFound.
func (s *Sessions) Get(ctx context.Context, tenant, clientID string) (*SessionRecord, uint64, error) {
	key, err := sessionKey(tenant, clientID)
	if err != nil {
		return nil, 0, err
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	h, cur, _, err := s.find(ctx, key, false)
	if err != nil {
		return nil, 0, err
	}

	if cur.state != stateLive {
		return nil, 0, fmt.Errorf("cluster: get session %q of tenant %q: %w", clientID, tenant, tether.ErrNotFound)
	}

	return cur.rec, tagRev(h.loc, cur.rev), nil
}

// SessionEntry is one session Entries or OwnedBy found: the tenant and client
// ID its key names, its record and the key's revision.
type SessionEntry struct {
	Tenant   string
	ClientID string
	Record   *SessionRecord
	Revision uint64
}

// List returns every live session of a tenant, in no particular order. It reads
// the whole tenant through a watcher, so it costs a pass over the tenant's
// keys.
func (s *Sessions) List(ctx context.Context, tenant string) ([]*SessionRecord, error) {
	entries, err := s.Entries(ctx, tenant)
	if err != nil {
		return nil, err
	}

	out := make([]*SessionRecord, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Record)
	}

	return out, nil
}

// Entries is List with each session's client ID and revision.
func (s *Sessions) Entries(ctx context.Context, tenant string) ([]SessionEntry, error) {
	probe, err := sessionKey(tenant, "x")
	if err != nil {
		return nil, err
	}

	prefix, _, _ := strings.Cut(probe, ".")

	return s.scan(ctx, prefix+".*", "list sessions", nil)
}

// OwnedBy returns every live session of the cell, in any tenant, whose record
// names one of nodeIDs as its owner, in no particular order. It reads every
// session key of the cell through a watcher, so it costs one pass over the
// cell however many nodes it asks for, plus a read of the state key of each
// split record it returns. The revisions are those the pass read: a write
// that uses one loses its CAS if the key moved since.
func (s *Sessions) OwnedBy(ctx context.Context, nodeIDs ...string) ([]SessionEntry, error) {
	if len(nodeIDs) == 0 {
		return nil, fmt.Errorf("cluster: owned sessions: no node ID: %w", tether.ErrInvalidInput)
	}

	want := make(map[string]struct{}, len(nodeIDs))

	for _, id := range nodeIDs {
		if id == "" {
			return nil, fmt.Errorf("cluster: owned sessions: empty node ID: %w", tether.ErrInvalidInput)
		}

		want[id] = struct{}{}
	}

	return s.scan(ctx, ownershipFilter, "list owned sessions", func(rec *SessionRecord) bool {
		_, ok := want[rec.Owner]

		return ok
	})
}

// scan reads the session keys under filter through a watcher and returns
// those whose record keep accepts (all of them when keep is nil), each with
// its state. filter must match session keys only, never state keys.
//
// With a sharded layout it reads every shard, then the old bucket while that
// has not retired, in that order: a session that moves between the two
// passes is in the old bucket's pass as a forward record. A forward whose
// session the shards' pass did not have is looked up again (find), which
// finishes a move that stopped halfway. A session in both is the shard's.
func (s *Sessions) scan(ctx context.Context, filter, op string, keep func(*SessionRecord) bool) ([]SessionEntry, error) {
	hL, err := s.handles(ctx)
	if err != nil {
		return nil, err
	}

	var (
		out  []SessionEntry
		seen map[string]struct{}
	)

	ss := s.shards.Load()

	if ss != nil {
		seen = make(map[string]struct{})

		for i := range ss.n {
			h, herr := s.handlesAt(ctx, 1+i)
			if herr != nil {
				return nil, herr
			}

			got, serr := s.scanBucket(ctx, h, filter, op, keep)
			if serr != nil {
				return nil, serr
			}

			for _, e := range got {
				seen[e.Tenant+"\x00"+e.ClientID] = struct{}{}
				e.Revision = tagRev(h.loc, e.Revision)
				out = append(out, e)
			}
		}

		if ss.retired.Load() {
			return out, nil
		}
	}

	got, err := s.scanBucket(ctx, hL, filter, op, keep)
	if err != nil {
		return nil, err
	}

	for _, e := range got {
		if _, dup := seen[e.Tenant+"\x00"+e.ClientID]; dup {
			continue
		}

		if !e.Record.Moved {
			out = append(out, e)

			continue
		}

		key, kerr := sessionKey(e.Tenant, e.ClientID)
		if kerr != nil {
			continue
		}

		h, cur, _, ferr := s.find(ctx, key, false)
		if ferr != nil {
			return nil, s.wrapErr(op, ferr)
		}

		if cur.state != stateLive || cur.rec.Moved || keep != nil && !keep(cur.rec) {
			continue
		}

		out = append(out, SessionEntry{Tenant: e.Tenant, ClientID: e.ClientID, Record: cur.rec, Revision: tagRev(h.loc, cur.rev)})
	}

	return out, nil
}

// scanBucket is scan over one bucket, with its own revisions, forward
// records included.
func (s *Sessions) scanBucket(ctx context.Context, h *sessionHandles, filter, op string, keep func(*SessionRecord) bool) ([]SessionEntry, error) {
	w, err := h.kv.Watch(ctx, filter, jetstream.IgnoreDeletes())
	if err != nil {
		return nil, s.wrapErr(op, err)
	}
	defer s.stopWatcher(w)

	var out []SessionEntry

	for {
		select {
		case <-ctx.Done():
			return nil, s.wrapErr(op, ctx.Err())
		case e, ok := <-w.Updates():
			if !ok {
				return nil, fmt.Errorf("cluster: %s: watcher closed: %w", op, ErrUnavailable)
			}

			if e == nil {
				if err := s.readStates(ctx, h, op, out); err != nil {
					return nil, s.wrapErr(op, err)
				}

				return out, nil
			}

			tenant, clientID, kerr := splitSessionKey(e.Key())
			if kerr != nil {
				s.c.logger.Warn("skipping undecodable session key", "key", e.Key(), "error", kerr)

				continue
			}

			rec, derr := decodeSession(e.Value())
			if derr != nil {
				s.c.logger.Warn("skipping undecodable session record", "key", e.Key(), "error", derr)

				continue
			}

			if keep != nil && !keep(rec) {
				continue
			}

			out = append(out, SessionEntry{Tenant: tenant, ClientID: clientID, Record: rec, Revision: e.Revision()})
		}
	}
}

// stopWatcher stops a KV watcher, and logs the error rather than losing it.
func (s *Sessions) stopWatcher(w jetstream.KeyWatcher) {
	if err := w.Stop(); err != nil {
		s.c.logger.Debug("stopping kv watcher", "error", err)
	}
}

func (s *Sessions) watcherSnapshot(loc int) []*ownedWatch {
	s.wmu.Lock()
	defer s.wmu.Unlock()

	var out []*ownedWatch

	for _, w := range s.watchers {
		if w.loc == loc {
			out = append(out, w)
		}
	}

	return out
}

// keyedMutex is a lock per key that frees its entry when nobody holds or waits
// for it, so the map holds only the keys in use.
type keyedMutex struct {
	mu sync.Mutex
	m  map[string]*keyLock
}

type keyLock struct {
	token chan struct{} // holds one token while the lock is taken
	refs  int           // holders and waiters
}

// lock takes the lock on key, or fails when ctx ends first. Call the returned
// func to release it.
func (k *keyedMutex) lock(ctx context.Context, key string) (func(), error) {
	k.mu.Lock()

	if k.m == nil {
		k.m = make(map[string]*keyLock)
	}

	e := k.m[key]
	if e == nil {
		e = &keyLock{token: make(chan struct{}, 1)}
		k.m[key] = e
	}

	e.refs++

	k.mu.Unlock()

	select {
	case e.token <- struct{}{}:
		return func() {
			<-e.token
			k.release(key, e)
		}, nil
	case <-ctx.Done():
		k.release(key, e)

		return nil, ctx.Err()
	}
}

func (k *keyedMutex) release(key string, e *keyLock) {
	k.mu.Lock()
	defer k.mu.Unlock()

	e.refs--

	if e.refs == 0 {
		delete(k.m, key)
	}
}

func (k *keyedMutex) size() int {
	k.mu.Lock()
	defer k.mu.Unlock()

	return len(k.m)
}
