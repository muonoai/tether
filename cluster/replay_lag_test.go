package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether/subject"
)

// laggingStream makes its first ordered consumers read a tenant that has no
// messages. Such a consumer looks the way one on a replica far behind the log
// does: nothing pending, nothing delivered, and no message ever.
type laggingStream struct {
	jetstream.Stream

	left int
}

func (s *laggingStream) OrderedConsumer(ctx context.Context, cfg jetstream.OrderedConsumerConfig) (jetstream.Consumer, error) {
	if s.left > 0 {
		s.left--

		cfg.FilterSubjects = []string{subject.LogTenantAll("ttnt_nobody")}
	}

	return s.Stream.OrderedConsumer(ctx, cfg)
}

type laggingJS struct {
	jetstream.JetStream

	s *laggingStream
}

func (j *laggingJS) Stream(ctx context.Context, name string) (jetstream.Stream, error) {
	st, err := j.JetStream.Stream(ctx, name)
	if err != nil {
		return nil, err
	}

	j.s.Stream = st

	return j.s, nil
}

// A replay whose consumer landed on a replica behind the log ends soon, so
// the session tries again on another one. It used to wait out the stall watch
// each time, and after a partition a session with a long backlog went quiet
// for 5 s every time its next consumer landed on the healed server
// (TestNATSMinorityNoAcks in the chaos suite).
func TestReplayLeavesLaggingReplica(t *testing.T) {
	conns, cfg := startCellConns(t, 1)
	c := conns[0]

	app := NewLog(c, cfg)
	for range 5 {
		mustAppend(t, app, LogMessage{Tenant: testTenant, Topic: "t"})
	}

	c.js = &laggingJS{JetStream: c.js, s: &laggingStream{left: 1}}
	l := NewLog(c, cfg)

	col := newCollector()
	began := time.Now()

	err := l.Replay(tctx(t, 20*time.Second), testTenant, 1, 5, col.fn)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("replay on a lagging replica gave %v, want ErrUnavailable", err)
	}

	if took := time.Since(began); took >= defaultReplayStallAfter {
		t.Fatalf("took %s to leave the lagging replica, no sooner than the stall watch", took)
	}

	if err := l.Replay(tctx(t, 20*time.Second), testTenant, 1, 5, col.fn); err != nil {
		t.Fatal(err)
	}

	if got := seqs(col.snapshot()); len(got) != 5 {
		t.Fatalf("got %v, want all 5", got)
	}

	waitNoConsumers(t, l)
}
