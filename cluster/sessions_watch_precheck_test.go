package cluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/nats-io/nats.go/jetstream"
)

// fakeEntry is a KV watch entry with no NATS behind it.
type fakeEntry struct {
	key string
	rev uint64
	op  jetstream.KeyValueOp
	val []byte
}

func (e fakeEntry) Bucket() string                  { return "sessions" }
func (e fakeEntry) Key() string                     { return e.key }
func (e fakeEntry) Value() []byte                   { return e.val }
func (e fakeEntry) Revision() uint64                { return e.rev }
func (e fakeEntry) Created() time.Time              { return time.Time{} }
func (e fakeEntry) Delta() uint64                   { return 0 }
func (e fakeEntry) Operation() jetstream.KeyValueOp { return e.op }

func putEntry(key string, rev uint64, val string) fakeEntry {
	return fakeEntry{key: key, rev: rev, op: jetstream.KeyValuePut, val: []byte(val)}
}

// fullRecord is a session record with every field set, the size of a busy
// persistent session.
func fullRecord(owner string, epoch uint64) *SessionRecord {
	zero := byte(0)

	return &SessionRecord{
		Owner: owner, Epoch: epoch, Clean: true, ProtocolVersion: 5,
		Username: "akey_01jd8x3v6q", DeviceID: "tdev_01jd8x3v6q", ExpirySeconds: 3600,
		Subscriptions: []SubRecord{
			{Filter: "devices/+/cmd", QoS: 1, NoLocal: true, RetainAsPublished: true, RetainHandling: 1, Identifier: 7},
			{Filter: "$share/g/telemetry/#", QoS: 2},
		},
		Cursor: 1 << 40,
		Will: &WillRecord{
			Topic: "devices/7/status", Payload: []byte("offline"), QoS: 1, Retain: true, DelaySeconds: 30,
			Props: Props{
				User:          []UserProperty{{"k", "1"}},
				ContentType:   "text/plain",
				ResponseTopic: "reply/me",
				MessageExpiry: 60,
				PayloadFormat: &zero,
			},
		},
		QoS2In:         map[uint16]string{1: "d.t.a"},
		QoS2Out:        map[uint16]OutRecord{2: {Seq: 99, State: 1}},
		DoneThrough:    1<<40 + 5,
		Pending:        []uint64{1<<40 + 1, 1<<40 + 3},
		QoS2Done:       []uint64{1<<40 + 4},
		DisconnectedAt: time.Date(2026, 10, 23, 12, 0, 0, 5, time.UTC),
	}
}

func mustJSON(t testing.TB, v any) string {
	t.Helper()

	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}

	return string(b)
}

// The pre-check in consume relies on how encoding/json writes a record: Owner
// first, unescaped, then Epoch. A change to SessionRecord that breaks that
// fails here, not in a takeover nobody noticed.
func TestSessionRecordHead(t *testing.T) {
	for _, rec := range []*SessionRecord{fullRecord("node-7_b", 42), {Owner: "node-7_b", Epoch: 42}} {
		got := mustJSON(t, rec)
		if want := `{"owner":"node-7_b","epoch":42`; !strings.HasPrefix(got, want) {
			t.Fatalf("record starts %.40q, want %q", got, want)
		}
	}

	// An empty owner is written too: Owner has no omitempty.
	if got := mustJSON(t, &SessionRecord{}); !strings.HasPrefix(got, `{"owner":"",`) {
		t.Fatalf("empty record is %s", got)
	}
}

// hasOwnerKey only looks for ASCII spellings of "owner". That is enough only
// while no other rune folds to one of its letters, under either of the folds
// encoding/json has used for matching keys.
func TestOwnerLettersFoldOnlyInASCII(t *testing.T) {
	for r := rune(0x80); r <= unicode.MaxRune; r++ {
		for _, c := range "owner" {
			if strings.EqualFold(string(r), string(c)) || unicode.ToUpper(unicode.ToLower(r)) == unicode.ToUpper(c) {
				t.Fatalf("%U folds to %q", r, c)
			}
		}
	}
}

// otherOwnerCases are records with what otherOwner should say about them for
// node n1. Every false is a record that is decoded.
var otherOwnerCases = []struct {
	name string
	data string
	want bool
}{
	{"canonical, other owner", `{"owner":"n2","epoch":3,"cursor":9}`, true},
	{"canonical, this node", `{"owner":"n1","epoch":3}`, false},
	{"owner with n1 as a prefix", `{"owner":"n10","epoch":3}`, true},
	{"owner that is a prefix of n1", `{"owner":"n","epoch":3}`, true},
	{"empty owner", `{"owner":"","epoch":0}`, true},
	{"owner-like value", `{"owner":"n2","username":"owner"}`, false},
	{"reordered", `{"epoch":3,"owner":"n1"}`, false},
	{"reordered, other owner", `{"epoch":3,"owner":"n2"}`, false},
	{"spaced", `{ "owner": "n1", "epoch": 3 }`, false},
	{"escaped owner value", `{"owner":"n1","epoch":3}`, false},
	{"escaped owner key", `{"owner":"n1","epoch":3}`, false},
	{"escape later on", `{"owner":"n2","username":"a\"b"}`, false},
	{"duplicate owner key", `{"owner":"n2","epoch":3,"owner":"n1"}`, false},
	{"duplicate owner key, other case", `{"owner":"n2","OwNeR":"n1"}`, false},
	{"capitalised first key", `{"Owner":"n2","epoch":3}`, false},
	{"no closing quote", `{"owner":"n2`, false},
	{"not a record", `[]`, false},
	{"empty", ``, false},
	{"invalid after the head", `{"owner":"n2",}`, true},
}

func TestOtherOwner(t *testing.T) {
	for _, tc := range otherOwnerCases {
		if got := otherOwner([]byte(tc.data), "n1"); got != tc.want {
			t.Errorf("%s: otherOwner(%s) = %v, want %v", tc.name, tc.data, got, tc.want)
		}
	}

	if !otherOwner([]byte(mustJSON(t, fullRecord("n2", 9))), "n1") {
		t.Error("a full record of n2 is not provably foreign")
	}

	if otherOwner([]byte(mustJSON(t, fullRecord("n1", 9))), "n1") {
		t.Error("a full record of n1 is foreign")
	}
}

// Wherever otherOwner says a record is someone else's, decoding it agrees, or
// the record does not decode at all (which consume would skip as well).
func FuzzOtherOwner(f *testing.F) {
	for _, tc := range otherOwnerCases {
		f.Add([]byte(tc.data), "n1")
	}

	f.Add([]byte(mustJSON(f, fullRecord("n2", 9))), "n1")
	f.Add([]byte(mustJSON(f, fullRecord("n1", 9))), "n1")

	f.Fuzz(func(t *testing.T, data []byte, node string) {
		if !otherOwner(data, node) {
			return
		}

		var rec SessionRecord
		if err := json.Unmarshal(data, &rec); err == nil && rec.Owner == node {
			t.Fatalf("otherOwner(%q, %q) is true, but the record decodes to owner %q", data, node, rec.Owner)
		}
	})
}

func TestOwnedWatchConsumeSkipsForeignRecords(t *testing.T) {
	w := newBareWatch()
	w.owned["t.own"] = ownedState{rev: 50, epoch: 1}

	for i := range 40 {
		w.consume(putEntry(fmt.Sprintf("t.k%d", i), uint64(i+1), mustJSON(t, fullRecord("n2", 1))))
	}

	// This node's own write, delivered after the write returned.
	w.consume(putEntry("t.own", 50, mustJSON(t, fullRecord("n1", 1))))

	if n := w.decoded.Load(); n != 0 {
		t.Fatalf("decoded %d records, want none", n)
	}

	if f := w.drain(); len(f) != 0 {
		t.Fatalf("fired %+v", f)
	}

	if len(w.owned) != 1 {
		t.Fatalf("tracked %v", w.owned)
	}

	// A record naming this node is decoded and learned.
	w.consume(putEntry("t.mine", 60, mustJSON(t, fullRecord("n1", 4))))

	if st := w.owned["t.mine"]; st.rev != 60 || st.epoch != 4 {
		t.Fatalf("t.mine tracked as %+v", st)
	}

	if n := w.decoded.Load(); n != 1 {
		t.Fatalf("decoded %d records, want 1", n)
	}
}

// Keys with a write in flight or a floor are decoded and handled as before:
// the parked takeover still fires when the write fails, and the floor is
// cleared by the first event past it.
func TestOwnedWatchConsumeInFlightAndFloor(t *testing.T) {
	w := newBareWatch()
	w.owned[testKey] = ownedState{rev: 5, epoch: 1}

	w.begin(testKey)
	w.consume(putEntry(testKey, 8, `{"owner":"n2","epoch":2}`))
	w.end(testKey, 0, &SessionRecord{Owner: "n1", Epoch: 1}, false, false)

	if f := w.drain(); len(f) != 1 || f[0].rec == nil || f[0].rec.Owner != "n2" {
		t.Fatalf("fires = %+v, want the parked takeover", f)
	}

	w.floors["t.gone"] = 9
	w.consume(putEntry("t.gone", 10, `{"owner":"n2","epoch":1}`))

	if f := w.drain(); len(f) != 0 {
		t.Fatalf("fired %+v", f)
	}

	w.checkClean(t)
}

// A takeover of an owned key fires whatever the new record looks like, and so
// do deletes and purges. Records that name this node in an odd way are still
// learned.
func TestOwnedWatchConsumeOwnedKeys(t *testing.T) {
	takeovers := []string{
		mustJSON(t, fullRecord("n2", 2)),
		`{"owner":"n1","epoch":2}`, // this node, a later epoch
		`{"epoch":2,"owner":"n2"}`,
		`{"owner":"n2","epoch":2}`,
		`{"owner":"n1","epoch":2,"owner":"n2"}`,
	}

	for _, data := range takeovers {
		w := newBareWatch()
		w.owned[testKey] = ownedState{rev: 5, epoch: 1}

		w.consume(putEntry(testKey, 6, data))

		f := w.drain()
		if len(f) != 1 || f[0].deleted || f[0].rec == nil {
			t.Fatalf("%s: fires = %+v, want one takeover", data, f)
		}

		if len(w.owned) != 0 {
			t.Fatalf("%s: still tracked", data)
		}
	}

	for _, op := range []jetstream.KeyValueOp{jetstream.KeyValueDelete, jetstream.KeyValuePurge} {
		w := newBareWatch()
		w.owned[testKey] = ownedState{rev: 5, epoch: 1}

		w.consume(fakeEntry{key: testKey, rev: 9, op: op})

		if f := w.drain(); len(f) != 1 || !f[0].deleted || f[0].rec != nil {
			t.Fatalf("%v: fires = %+v, want one deletion", op, f)
		}

		if n := w.decoded.Load(); n != 0 {
			t.Fatalf("%v: decoded %d records", op, n)
		}
	}

	learned := []string{
		`{"epoch":3,"owner":"n1"}`,
		`{"owner":"n1","epoch":3}`,
		`{"owner":"n1","epoch":3}`,
		`{ "owner" : "n1", "epoch" : 3 }`,
		`{"owner":"n2","epoch":3,"Owner":"n1"}`,
	}

	for _, data := range learned {
		w := newBareWatch()

		w.consume(putEntry(testKey, 6, data))

		if st, ok := w.owned[testKey]; !ok || st.rev != 6 || st.epoch != 3 {
			t.Fatalf("%s: tracked %+v, %v", data, st, ok)
		}
	}
}

// Through a real cell: records of other nodes, before and after the watch
// starts, are not decoded, while a session this node owned before the watch
// started is still learned, and its takeover and deletion still fire.
func TestWatchOwnedSkipsForeignRecords(t *testing.T) {
	cell := startCell(t, 2)
	a, b := cell[0], cell[1]
	ctx := tctx(t, 60*time.Second)

	type lost struct {
		clientID string
		deleted  bool
	}

	events := make(chan lost, 16)

	for i := range 20 {
		if _, _, _, err := b.Acquire(ctx, testTenant, fmt.Sprintf("early-%d", i), "n2"); err != nil {
			t.Fatal(err)
		}
	}

	_, preRev, _, err := b.Acquire(ctx, testTenant, "pre", "n1")
	if err != nil {
		t.Fatal(err)
	}

	stop, err := a.WatchOwned(ctx, "n1", func(_, clientID string, _ *SessionRecord, deleted bool) {
		events <- lost{clientID, deleted}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stop()

	a.wmu.Lock()
	w := a.watchers[0]
	a.wmu.Unlock()

	if _, _, _, err = a.Acquire(ctx, testTenant, "own", "n1"); err != nil {
		t.Fatal(err)
	}

	for i := range 30 {
		if _, _, _, aerr := b.Acquire(ctx, testTenant, fmt.Sprintf("late-%d", i), "n2"); aerr != nil {
			t.Fatal(aerr)
		}
	}

	expect := func(want lost) {
		t.Helper()

		select {
		case ev := <-events:
			if ev != want {
				t.Fatalf("event %+v, want %+v", ev, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("no event, want %+v", want)
		}
	}

	if _, _, _, err = b.Acquire(ctx, testTenant, "own", "n2"); err != nil {
		t.Fatal(err)
	}

	expect(lost{"own", false})

	if err = b.Delete(ctx, testTenant, "pre", preRev); err != nil {
		t.Fatal(err)
	}

	expect(lost{"pre", true})

	// The watch delivers in order, so it has read all 50 records of n2 by now.
	// What it decoded: "pre" in its first pass, perhaps its own acquire of
	// "own" if the watch delivered it before the write returned, and the
	// takeover of "own".
	if n := w.decoded.Load(); n > 3 {
		t.Fatalf("decoded %d records, want at most 3", n)
	}
}

// BenchmarkOwnedWatchConsume measures consume on a busy persistent record. The
// foreign case is most of what a node reads in a large cell, own-acked is its
// own writes delivered after they returned, and decoded is a foreign record the
// pre-check cannot prove irrelevant, which costs what every record cost before.
func BenchmarkOwnedWatchConsume(b *testing.B) {
	canonical := []byte(mustJSON(b, fullRecord("n2", 1)))

	// The same record with its first two fields swapped.
	reordered := bytes.Replace(canonical, []byte(`{"owner":"n2","epoch":1,`), []byte(`{"epoch":1,"owner":"n2",`), 1)

	for _, bc := range []struct {
		name  string
		owner string
		data  []byte
	}{
		{"foreign", "", canonical},
		{"own-acked", "n1", []byte(mustJSON(b, fullRecord("n1", 1)))},
		{"decoded", "", reordered},
	} {
		b.Run(bc.name, func(b *testing.B) {
			w := newBareWatch()
			if bc.owner != "" {
				w.owned[testKey] = ownedState{rev: 1 << 62, epoch: 1}
			}

			fe := putEntry(testKey, 1, "")
			fe.val = bc.data

			var e jetstream.KeyValueEntry = fe // boxed once, not per call

			b.SetBytes(int64(len(bc.data)))
			b.ReportAllocs()

			for b.Loop() {
				w.consume(e)
			}

			if bc.name != "decoded" && w.decoded.Load() != 0 {
				b.Fatal("decoded a record the pre-check should skip")
			}
		})
	}
}
