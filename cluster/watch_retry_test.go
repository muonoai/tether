package cluster

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// silentKV is a bucket whose first watches nobody answers: each waits its
// context out, the way a consumer create does while the bucket's stream
// elects a leader.
type silentKV struct {
	jetstream.KeyValue

	misses atomic.Int32
}

func (k *silentKV) wait(ctx context.Context) error {
	if k.misses.Add(-1) < 0 {
		return nil
	}

	<-ctx.Done()

	return ctx.Err()
}

func (k *silentKV) Watch(ctx context.Context, keys string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if err := k.wait(ctx); err != nil {
		return nil, err
	}

	return k.KeyValue.Watch(ctx, keys, opts...)
}

func (k *silentKV) WatchFiltered(ctx context.Context, keys []string, opts ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	if err := k.wait(ctx); err != nil {
		return nil, err
	}

	return k.KeyValue.WatchFiltered(ctx, keys, opts...)
}

// silentGet puts a responder in front of the message get API at subj that
// ignores the first misses requests and passes the rest on. nc must not be the
// asking connection, which hears nothing of its own. It returns the subject to
// ask instead.
func silentGet(t *testing.T, nc *nats.Conn, subj string, misses int32) string {
	t.Helper()

	var n atomic.Int32

	front := "test.silent." + nats.NewInbox()

	sub, err := nc.Subscribe(front, func(m *nats.Msg) {
		if n.Add(1) > misses {
			_ = nc.PublishRequest(subj, m.Reply, m.Data)
		}
	})
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = sub.Unsubscribe() })

	if err := nc.Flush(); err != nil {
		t.Fatal(err)
	}

	return front
}

// unansweredBound is how long a call may take whose first request nobody
// answers: retryAttempt for that one, and room for a loaded machine. It is
// under the 5 s the broker gives a listing, which used to run out on one
// unanswered request and left a node listing its own clients only
// (TestClientsClusterWide).
const unansweredBound = 4 * time.Second

func TestSessionListRetriesUnansweredWatch(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	s := NewSessions(conns[0], cfg)

	ctx := tctx(t, 20*time.Second)

	if _, _, _, err := s.Acquire(ctx, testTenant, "c1", "n1"); err != nil {
		t.Fatal(err)
	}

	h, err := s.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	quiet := &silentKV{KeyValue: h.kv}
	quiet.misses.Store(1)
	h.kv = quiet

	got, err := s.Entries(tctx(t, unansweredBound), testTenant)
	if err != nil {
		t.Fatalf("listing through an unanswered watch: %v", err)
	}

	if len(got) != 1 || got[0].ClientID != "c1" {
		t.Fatalf("listed %v, want c1", got)
	}
}

// A CONNECT reads its session before it takes it, so one unanswered read must
// not use up the CONNECT's time.
func TestSessionReadRetriesUnansweredGet(t *testing.T) {
	conns, cfg := startCellConns(t, 2)
	c := conns[0]
	s := NewSessions(c, cfg)

	h, err := s.handles(tctx(t, 20*time.Second))
	if err != nil {
		t.Fatal(err)
	}

	h.getMsg = silentGet(t, conns[1].nc, h.getMsg, 1)

	if _, _, _, err := s.Acquire(tctx(t, unansweredBound), testTenant, "c1", "n1"); err != nil {
		t.Fatalf("acquire through an unanswered read: %v", err)
	}
}

// A tenant's retained messages load, and its watch starts, through one
// unanswered watch and one unanswered read of the leader's mark each. The
// watch outlives the attempt that opened it.
func TestRetainedRetriesUnansweredRequests(t *testing.T) {
	conns, cfg := startCellConns(t, 2)
	c := conns[0]
	r := NewRetained(c, cfg)

	ctx := tctx(t, 30*time.Second)
	put := func(topic string) {
		t.Helper()

		if err := r.Put(ctx, testTenant, topic, LogMessage{Payload: []byte("x"), QoS: 1}, 0); err != nil {
			t.Fatal(err)
		}
	}

	put("a/1")

	h, err := r.handles(ctx)
	if err != nil {
		t.Fatal(err)
	}

	direct, kv := h.getMsg, h.kv

	arm := func() {
		quiet := &silentKV{KeyValue: kv}
		quiet.misses.Store(1)
		h.kv = quiet
		h.getMsg = silentGet(t, conns[1].nc, direct, 1)
	}

	arm()

	// Two unanswered requests, so twice the bound.
	got, err := r.Load(tctx(t, 2*unansweredBound), testTenant)
	if err != nil {
		t.Fatalf("load through unanswered requests: %v", err)
	}

	if len(got) != 1 || got[0].Topic != "a/1" {
		t.Fatalf("loaded %v, want a/1", got)
	}

	arm()

	topics := make(chan string, 4)

	w, err := r.Watch(ctx, testTenant, func(topic string, _ *LogMessage, _ bool) { topics <- topic })
	if err != nil {
		t.Fatalf("watch through unanswered requests: %v", err)
	}

	defer w.Stop()

	next := func(want string) {
		t.Helper()

		select {
		case got := <-topics:
			if got != want {
				t.Fatalf("watch reported %s, want %s", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("watch never reported %s", want)
		}
	}

	next("a/1")
	time.Sleep(retryAttempt + 200*time.Millisecond) // past the attempt's own bound
	put("a/2")
	next("a/2")
}
