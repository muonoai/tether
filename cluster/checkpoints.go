package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"sync/atomic"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether"
)

// Cursor checkpoints (Config.CursorCheckpoints).
//
// A live session with nothing in flight has the cursor of its tenant's live
// position, so every such session of a tenant on a node says the same thing
// once a second. The node says it once instead: every second it writes, for
// each tenant, the lowest cursor among its sessions that follow (P), and those
// sessions stop writing a cursor that only moved. A follower's record names the
// checkpoint (FollowRecord), and the next owner folds P into the record when it
// takes the session over (Resolve).
//
// That is safe because P is never above the cursor a follower's own write
// would have stored, and every claim a record makes ("dealt with up to here")
// stays true. Three rules keep it so. A node adds a session to its followers
// before it writes the record that names its checkpoint, and FollowRecord.Gen
// is the first generation computed after the add, so every checkpoint a record
// can be resolved against counted the session. A node takes a session out of
// its followers only once a write that names no checkpoint is acknowledged, or
// once a read shows the record moved on. And a checkpoint only counts for the
// epoch the record had when it was written (FollowRecord.Epoch), so a takeover
// that keeps the previous owner's state does not keep its checkpoint.

// CheckpointParts is how many keys a node spreads its tenants over: a
// tenant's checkpoint is in part CheckpointPart(tenant).
const CheckpointParts = 8

// CheckpointPart is the part of a node's checkpoint that holds tenant.
func CheckpointPart(tenant string) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(tenant))

	return int(h.Sum32() % CheckpointParts)
}

// FollowRecord names the checkpoint a session's cursor follows: part Part of
// node Node's incarnation Inc (its start time, Unix nanoseconds), from
// generation Gen on, while the session's record is at Epoch.
type FollowRecord struct {
	Node  string `json:"node"`
	Inc   int64  `json:"inc"`
	Part  int    `json:"part"`
	Epoch uint64 `json:"epoch"`
	Gen   uint64 `json:"gen"`
}

// Checkpoint is one part of a node's checkpoint: for each tenant, the lowest
// cursor of the node's sessions of that tenant that follow, at generation
// Gen.
type Checkpoint struct {
	Node    string            `json:"node"`
	Inc     int64             `json:"inc"`
	Part    int               `json:"part"`
	Gen     uint64            `json:"gen"`
	Tenants map[string]uint64 `json:"tenants"`
}

// Resolve folds cp into rec when rec follows it: a copy with Cursor at least
// cp's value for tenant, DoneThrough at least Cursor, Pending and QoS2Done
// above Cursor only, and no Follow, and true. It returns rec itself and false
// when rec follows no checkpoint, follows another one or one of an earlier
// epoch, cp is older than the record's generation, or cp has no value for
// tenant: the record's own Cursor then stands. cp may be nil.
func (r *SessionRecord) Resolve(tenant string, cp *Checkpoint) (*SessionRecord, bool) {
	f := r.Follow
	if f == nil || cp == nil || f.Epoch != r.Epoch ||
		cp.Node != f.Node || cp.Inc != f.Inc || cp.Part != f.Part || cp.Gen < f.Gen {
		return r, false
	}

	p, ok := cp.Tenants[tenant]
	if !ok {
		return r, false
	}

	out := *r
	out.Follow = nil
	out.Cursor = max(r.Cursor, p)
	out.DoneThrough = max(r.DoneThrough, out.Cursor)
	out.Pending = above(r.Pending, out.Cursor)
	out.QoS2Done = above(r.QoS2Done, out.Cursor)

	return &out, true
}

// above is the sequences of seqs above c, nil when none.
func above(seqs []uint64, c uint64) []uint64 {
	var out []uint64

	for _, seq := range seqs {
		if seq > c {
			out = append(out, seq)
		}
	}

	return out
}

// Follows reports whether r names a checkpoint it can still be resolved
// against: one written at the record's epoch.
func (r *SessionRecord) Follows() bool {
	return r.Follow != nil && r.Follow.Epoch == r.Epoch
}

// Checkpoints reads and writes the cell's cursor checkpoints in the cursors
// bucket, one key per part of each node incarnation:
// "<node>.<inc>.<part>". It is safe for concurrent use.
type Checkpoints struct {
	c       *Conn
	bucket  string
	enabled bool

	kv   atomic.Pointer[jetstream.KeyValue]
	gate atomic.Pointer[Members]
}

// NewCheckpoints returns the checkpoints of the cell cfg names. The bucket
// must exist (Provision).
func NewCheckpoints(c *Conn, cfg Config) *Checkpoints {
	return &Checkpoints{c: c, bucket: cfg.CursorsBucket(), enabled: cfg.CursorCheckpoints}
}

// Gate makes following (Enabled) wait for m: true only while every live node
// of the cell can resolve a checkpoint (Members.allHave). Without a gate
// Config.CursorCheckpoints alone decides.
func (k *Checkpoints) Gate(m *Members) {
	k.gate.Store(m)
}

// Enabled reports whether sessions may follow checkpoints now: the node is
// configured for it and, under a gate, every live node can resolve them. A
// node of an older release reads only Cursor, which a following session's
// owner writes every 10 minutes, so the gate bounds what it replays, not
// whether it misses anything.
func (k *Checkpoints) Enabled() bool {
	if !k.enabled {
		return false
	}

	m := k.gate.Load()

	return m == nil || m.allHave(capCursorCheckpoints)
}

func (k *Checkpoints) handle(ctx context.Context) (jetstream.KeyValue, error) {
	if kv := k.kv.Load(); kv != nil {
		return *kv, nil
	}

	var kv jetstream.KeyValue

	err := retryUnanswered(ctx, func(actx context.Context) error {
		var oerr error

		kv, oerr = k.c.js.KeyValue(actx, k.bucket)

		return oerr
	})
	if err != nil {
		return nil, k.wrapErr("open cursors bucket", err)
	}

	k.kv.CompareAndSwap(nil, &kv)

	return *k.kv.Load(), nil
}

func (k *Checkpoints) wrapErr(op string, err error) error {
	if isTooLarge(err) {
		return wrapTooLarge(op, err)
	}

	return fmt.Errorf("cluster: %s: %w", op, err)
}

// checkpointKey is the key of part of node's incarnation inc.
func checkpointKey(node string, inc int64, part int) (string, error) {
	if err := checkNodeID(node); err != nil {
		return "", fmt.Errorf("cluster: checkpoint key: %w: %w", tether.ErrInvalidInput, err)
	}

	if inc <= 0 || part < 0 || part >= CheckpointParts {
		return "", fmt.Errorf("cluster: checkpoint key: incarnation %d, part %d: %w", inc, part, tether.ErrInvalidInput)
	}

	return node + "." + strconv.FormatInt(inc, 10) + "." + strconv.Itoa(part), nil
}

// Put stores cp under its node, incarnation and part. Only that node writes
// it, so it is a plain put.
func (k *Checkpoints) Put(ctx context.Context, cp *Checkpoint) error {
	key, err := checkpointKey(cp.Node, cp.Inc, cp.Part)
	if err != nil {
		return err
	}

	data, err := json.Marshal(cp)
	if err != nil {
		return fmt.Errorf("cluster: put checkpoint: %w", err)
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	kv, err := k.handle(ctx)
	if err != nil {
		return err
	}

	if _, err := kv.Put(ctx, key, data); err != nil {
		return k.wrapErr("put checkpoint", err)
	}

	return nil
}

// Get returns the checkpoint f names, as the bucket has it now (a replica may
// answer with an older one, which only fails Resolve's generation check).
// tether.ErrNotFound when there is none.
func (k *Checkpoints) Get(ctx context.Context, f FollowRecord) (*Checkpoint, error) {
	key, err := checkpointKey(f.Node, f.Inc, f.Part)
	if err != nil {
		return nil, err
	}

	ctx, cancel := opContext(ctx)
	defer cancel()

	kv, err := k.handle(ctx)
	if err != nil {
		return nil, err
	}

	e, err := kv.Get(ctx, key)
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, fmt.Errorf("cluster: get checkpoint %s: %w", key, tether.ErrNotFound)
	}

	if err != nil {
		return nil, k.wrapErr("get checkpoint", err)
	}

	cp := new(Checkpoint)
	if err := json.Unmarshal(e.Value(), cp); err != nil {
		return nil, fmt.Errorf("cluster: get checkpoint %s: %w", key, err)
	}

	// The key is the authority on whose checkpoint this is.
	cp.Node, cp.Inc, cp.Part = f.Node, f.Inc, f.Part

	return cp, nil
}
