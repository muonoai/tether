package cluster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// unansweredJS leaves the first opens of a stream unanswered, and hands out
// the stream it opens as an unansweredStream.
type unansweredJS struct {
	jetstream.JetStream

	s *unansweredStream
}

func (j *unansweredJS) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	if j.s.miss(&j.s.openMisses) {
		return nil, context.DeadlineExceeded
	}

	st, err := j.JetStream.Stream(ctx, name)
	if err != nil {
		return nil, err
	}

	j.s.mu.Lock()
	j.s.Stream = st
	j.s.mu.Unlock()

	return j.s, nil
}

// unansweredStream is a stream whose info, ordered and durable consumer
// creates and last-message reads go unanswered a set number of times each,
// the way a stream electing a leader drops them.
type unansweredStream struct {
	jetstream.Stream

	mu                                                                sync.Mutex
	openMisses, infoMisses, consumerMisses, durableMisses, lastMisses int

	// madeMisses are ordered consumer creates the server carries out and
	// whose answer is lost. durableMade are the same for durable creates,
	// and onMade, when set, runs after each of those.
	madeMisses, durableMade int
	onMade                  func()
}

func (s *unansweredStream) miss(n *int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if *n == 0 {
		return false
	}

	*n--

	return true
}

func (s *unansweredStream) left() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.openMisses + s.infoMisses + s.consumerMisses + s.durableMisses + s.lastMisses + s.madeMisses + s.durableMade
}

func (s *unansweredStream) Info(ctx context.Context, opts ...jetstream.StreamInfoOpt) (*jetstream.StreamInfo, error) {
	if s.miss(&s.infoMisses) {
		return nil, context.DeadlineExceeded
	}

	return s.Stream.Info(ctx, opts...)
}

func (s *unansweredStream) OrderedConsumer(ctx context.Context, cfg jetstream.OrderedConsumerConfig) (jetstream.Consumer, error) {
	if s.miss(&s.consumerMisses) {
		return nil, context.DeadlineExceeded
	}

	if s.miss(&s.madeMisses) {
		if _, err := s.Stream.OrderedConsumer(ctx, cfg); err != nil {
			return nil, err
		}

		return nil, context.DeadlineExceeded
	}

	return s.Stream.OrderedConsumer(ctx, cfg)
}

func (s *unansweredStream) CreateOrUpdateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	if s.miss(&s.durableMisses) {
		return nil, context.DeadlineExceeded
	}

	return s.Stream.CreateOrUpdateConsumer(ctx, cfg)
}

func (s *unansweredStream) CreateConsumer(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	if s.miss(&s.durableMisses) {
		return nil, context.DeadlineExceeded
	}

	if s.miss(&s.durableMade) {
		if _, err := s.Stream.CreateConsumer(ctx, cfg); err != nil {
			return nil, err
		}

		if s.onMade != nil {
			s.onMade()
		}

		return nil, context.DeadlineExceeded
	}

	return s.Stream.CreateConsumer(ctx, cfg)
}

func (s *unansweredStream) GetLastMsgForSubject(ctx context.Context, subj string) (*jetstream.RawStreamMsg, error) {
	if s.miss(&s.lastMisses) {
		return nil, context.DeadlineExceeded
	}

	return s.Stream.GetLastMsgForSubject(ctx, subj)
}

// A reader starts, and a replay finds the tenant's last message, through
// requests nobody answered: the broker starts a tenant's reader before a
// CONNECT's CONNACK, and on a loaded CI runner a CONNECT timed out when the
// log stream's info or the reader's consumer create went unanswered once
// and was waited out for the whole opTimeout.
func TestReaderRetriesUnansweredRequests(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	app := NewLog(c, cfg)
	last := mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "before"})

	s := &unansweredStream{openMisses: 1, infoMisses: 1, consumerMisses: 2, lastMisses: 1}
	c.js = &unansweredJS{JetStream: c.js, s: s}
	l := NewLog(c, cfg)

	start := time.Now()

	got, err := l.lastTenantSeq(tctx(t, 10*time.Second), testTenant)
	if err != nil {
		t.Fatalf("last message through an unanswered open and read: %v", err)
	}

	if got != last {
		t.Fatalf("last message %d, want %d", got, last)
	}

	col := newCollector()

	r, err := l.Reader(testTenant, 0, col.fn)
	if err != nil {
		t.Fatalf("reader through an unanswered info and two unanswered creates: %v", err)
	}

	defer r.Stop()

	if left := s.left(); left != 0 {
		t.Fatalf("%d unanswered requests left, so they were not sent again", left)
	}

	// Every miss fails at once, so the retries cost only their gaps.
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("took %s, not the retry gaps", took)
	}

	after := mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "after"})

	if got := seqs(col.waitFor(t, 1)); len(got) != 1 || got[0] != after {
		t.Fatalf("delivered %v, want [%d]: the reader starts after the last message", got, after)
	}
}

// The retained and sessions buckets open through unanswered requests: their
// first use can come on a CONNECT or a PUBLISH, and on a loaded CI runner an
// open that went unanswered once failed the call after the whole ctx.
func TestBucketOpenRetriesUnansweredRequests(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	flaky := &flakyJS{JetStream: c.js, openMisses: map[string]int{cfg.RetainedBucket(): 2, cfg.SessionsBucket(): 2}}
	c.js = flaky

	ctx := tctx(t, 10*time.Second)

	if err := NewRetained(c, cfg).Put(ctx, testTenant, "a/1", LogMessage{Payload: []byte("x"), QoS: 1}, 0); err != nil {
		t.Fatalf("retained put through two unanswered opens: %v", err)
	}

	if _, err := NewSessions(c, cfg).Entries(ctx, testTenant); err != nil {
		t.Fatalf("session list through two unanswered opens: %v", err)
	}

	if left := flaky.left(); left != 0 {
		t.Fatalf("%d unanswered opens left, so they were not sent again", left)
	}
}

// A shared group's first member on a node joins through a durable consumer
// create nobody answered: on a loaded CI runner the create went unanswered
// while the R3 durable another node had just made elected its leader, and
// the join failed once Join's 5 s ran out (TestSharedMemberLoss).
func TestSharedJoinRetriesUnansweredCreate(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	app := NewLog(c, cfg)

	s := &unansweredStream{durableMisses: 2}
	c.js = &unansweredJS{JetStream: c.js, s: s}

	sh := NewShared(c, cfg, NewLog(c, cfg))
	t.Cleanup(sh.Close)

	m := &member{}

	start := time.Now()
	mustJoin(t, sh, testTenant, "g", "s/#", m)

	if left := s.left(); left != 0 {
		t.Fatalf("%d unanswered creates left, so they were not sent again", left)
	}

	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("took %s, not the retry gaps", took)
	}

	mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "s/1", QoS: 1})
	waitFor(t, "the message handed to the member", 10*time.Second, func() bool { return m.count() == 1 })
}

// A create whose answer is lost has made the group's consumer all the same.
// The next attempt opens it, start and all: what was published in between is
// the group's.
func TestSharedJoinKeepsStartOfUnansweredCreate(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	app := NewLog(c, cfg)
	mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "s/before", Payload: []byte("before"), QoS: 1})

	s := &unansweredStream{durableMade: 1, onMade: func() {
		mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "s/1", Payload: []byte("between"), QoS: 1})
	}}
	c.js = &unansweredJS{JetStream: c.js, s: s}

	sh := NewShared(c, cfg, NewLog(c, cfg))
	t.Cleanup(sh.Close)

	m := &member{}
	mustJoin(t, sh, testTenant, "g", "s/#", m)

	if left := s.left(); left != 0 {
		t.Fatalf("%d lost answers left, so the group did not create its consumer", left)
	}

	mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "s/2", Payload: []byte("after"), QoS: 1})
	waitFor(t, "both messages handed to the member", 10*time.Second, func() bool { return m.count() == 2 })

	if got := tally(m); got["between"] != 1 || got["after"] != 1 {
		t.Fatalf("the member got %v, want what was published since the first create", got)
	}
}

// A consumer create whose answer is lost after the server made the consumer
// leaves that consumer behind. The replay's (30 s inactive) outlived
// TestReplaySettle's wait for the log to have none; it is deleted once a
// later create is answered.
func TestUnansweredCreateLeavesNoConsumer(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	s := &unansweredStream{madeMisses: 2}
	c.js = &unansweredJS{JetStream: c.js, s: s}
	l := NewLog(c, cfg)

	r, err := l.Reader(testTenant, 0, newCollector().fn)
	if err != nil {
		t.Fatalf("reader through two lost answers: %v", err)
	}

	if left := s.left(); left != 0 {
		t.Fatalf("%d lost answers left, so the creates were not sent again", left)
	}

	waitConsumers(t, l, 1)

	r.Stop()
	waitNoConsumers(t, l)
}
