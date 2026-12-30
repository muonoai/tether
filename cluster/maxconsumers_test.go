package cluster

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/muonoai/tether/cluster/clustertest"
)

// logBuffer collects a Conn's log for a test to read.
type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.b.Write(p)
}

// count is how many lines hold every one of parts.
func (l *logBuffer) count(parts ...string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	n := 0

lines:
	for line := range strings.Lines(l.b.String()) {
		for _, p := range parts {
			if !strings.Contains(line, p) {
				continue lines
			}
		}

		n++
	}

	return n
}

// cellStreams names every stream Provision makes for the cell.
func cellStreams(cfg Config) []string {
	return []string{
		cfg.LogStream(), cfg.ControlStream(),
		kvStreamPrefix + cfg.SessionsBucket(), kvStreamPrefix + cfg.RetainedBucket(), kvStreamPrefix + cfg.MembersBucket(),
		kvStreamPrefix + cfg.LoadBucket(), kvStreamPrefix + cfg.CursorsBucket(),
	}
}

// setMaxConsumers puts limit on every stream of the cell.
func setMaxConsumers(t *testing.T, c *Conn, cfg Config, limit int) {
	t.Helper()

	for _, name := range cellStreams(cfg) {
		st, err := c.js.Stream(tctx(t, 10*time.Second), name)
		if err != nil {
			t.Fatal(err)
		}

		sc := st.CachedInfo().Config
		sc.MaxConsumers = limit

		if _, err := c.js.UpdateStream(tctx(t, 10*time.Second), sc); err != nil {
			t.Fatal(err)
		}
	}
}

func checkMaxConsumers(t *testing.T, c *Conn, cfg Config, want int) {
	t.Helper()

	for _, name := range cellStreams(cfg) {
		st, err := c.js.Stream(tctx(t, 10*time.Second), name)
		if err != nil {
			t.Fatal(err)
		}

		if got := st.CachedInfo().Config.MaxConsumers; got != want {
			t.Errorf("%s has max_consumers %d, want %d", name, got, want)
		}
	}
}

// connectTo is a node of a cell on the servers at urls, logging to the
// returned buffer.
func connectTo(t *testing.T, urls []string) (*Conn, Config, *logBuffer) {
	t.Helper()

	cfg := DefaultConfig()
	cfg.Enabled = true
	cfg.NodeID = "n1"
	cfg.Cell = "c1"
	cfg.Mode = ModeExternal
	cfg.URLs = urls
	cfg.Replicas = min(3, len(urls))

	logs := &logBuffer{}

	c, err := Connect(tctx(t, 20*time.Second), cfg, slog.New(slog.NewTextHandler(logs, nil)))
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(c.Close)

	return c, cfg, logs
}

// A cell holds a log consumer and a retained watch per tenant and node, and
// nats-server 2.15 stops a stream without a limit of its own at 1000. The cell
// starts out here the way an earlier release left it, with unlimited (-1)
// streams, is refused at the 1001st tenant, and takes the rest once Provision
// has run again, with the first thousand still open.
func TestMoreTenantsThanServerConsumerDefault(t *testing.T) {
	const tenants = server.JSDefaultMaxConsumersPerStream + 100

	c, cfg, logs := connectTo(t, clustertest.Start(t, 3))

	if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
		t.Fatal(err)
	}

	setMaxConsumers(t, c, cfg, -1)

	l, ret := NewLog(c, cfg), NewRetained(c, cfg)

	read := func(i int) error {
		r, err := l.Reader(fmt.Sprintf("ttnt_%d", i), 1, func(LogMessage) error { return nil })
		if err == nil {
			t.Cleanup(r.Stop)
		}

		return err
	}

	watch := func(i int) error {
		w, err := ret.Watch(tctx(t, 20*time.Second), fmt.Sprintf("ttnt_%d", i), func(string, *LogMessage, bool) {})
		if err == nil {
			t.Cleanup(w.Stop)
		}

		return err
	}

	kinds := []struct {
		name, stream string
		open         func(int) error
	}{
		{"reader", cfg.LogStream(), read},
		{"retained watch", kvStreamPrefix + cfg.RetainedBucket(), watch},
	}

	for _, k := range kinds {
		for i := range server.JSDefaultMaxConsumersPerStream {
			if err := k.open(i); err != nil {
				t.Fatalf("%s %d: %v", k.name, i+1, err)
			}
		}

		c.limitLogged.Store(0)

		for range 3 {
			if err := k.open(server.JSDefaultMaxConsumersPerStream); !errors.Is(err, ErrConsumerLimit) {
				t.Fatalf("%s past the server's default limit: want ErrConsumerLimit, got %v", k.name, err)
			}
		}

		if n := logs.count("level=ERROR", "consumer limit", "stream="+k.stream); n != 1 {
			t.Errorf("%s: the limit was logged %d times at Error, want once", k.name, n)
		}
	}

	if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
		t.Fatal(err)
	}

	for _, k := range kinds {
		for i := server.JSDefaultMaxConsumersPerStream; i < tenants; i++ {
			if err := k.open(i); err != nil {
				t.Fatalf("%s %d after Provision raised the limit: %v", k.name, i+1, err)
			}
		}
	}
}

// Every stream and bucket gets the limit, new or made without one, whether
// the server is alone or in a cluster: the two check limits separately.
func TestProvisionSetsConsumerLimit(t *testing.T) {
	for _, servers := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d servers", servers), func(t *testing.T) {
			c, cfg, logs := connectTo(t, clustertest.Start(t, servers))

			for _, when := range []string{"new", "existing"} {
				if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
					t.Fatalf("%s: %v", when, err)
				}

				checkMaxConsumers(t, c, cfg, streamMaxConsumers)
				setMaxConsumers(t, c, cfg, -1)
			}

			if n := logs.count("NATS account limits"); n != 0 {
				t.Errorf("logged an account limit %d times without one", n)
			}
		})
	}
}

// An account with a consumer limit of its own refuses a stream that asks for
// more. Provision then leaves the stream without one, so the cell starts, new
// or not, and the account's limit is the one that applies.
func TestProvisionUnderAccountConsumerLimit(t *testing.T) {
	for _, servers := range []int{1, 3} {
		t.Run(fmt.Sprintf("%d servers", servers), func(t *testing.T) {
			const limit = 5

			nc := clustertest.StartCluster(t, servers)

			for _, s := range nc.Servers {
				err := s.GlobalAccount().UpdateJetStreamLimits(map[string]server.JetStreamAccountLimits{
					"": {MaxMemory: -1, MaxStore: -1, MaxStreams: -1, MaxConsumers: limit, MaxAckPending: -1, MemoryMaxStreamBytes: -1, StoreMaxStreamBytes: -1},
				})
				if err != nil {
					t.Fatal(err)
				}
			}

			c, cfg, logs := connectTo(t, nc.URLs())

			for _, when := range []string{"new", "existing"} {
				if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
					t.Fatalf("%s: %v", when, err)
				}

				checkMaxConsumers(t, c, cfg, -1)
			}

			if logs.count("level=WARN", "NATS account limits", "stream="+cfg.LogStream()) == 0 {
				t.Error("the account's limit was not logged")
			}

			l := NewLog(c, cfg)

			for i := range limit + 1 {
				r, err := l.Reader(fmt.Sprintf("ttnt_%d", i), 1, func(LogMessage) error { return nil })
				if err == nil {
					t.Cleanup(r.Stop)
				}

				if i < limit && err != nil {
					t.Fatalf("reader %d of %d: %v", i+1, limit, err)
				}

				if i == limit && !errors.Is(err, ErrConsumerLimit) {
					t.Fatalf("reader past the account's limit: want ErrConsumerLimit, got %v", err)
				}
			}
		})
	}
}

// recordJS records the stream configs it is asked for.
type recordJS struct {
	jetstream.JetStream

	made map[string]jetstream.StreamConfig
}

func (r *recordJS) CreateOrUpdateStream(ctx context.Context, sc jetstream.StreamConfig) (jetstream.Stream, error) {
	r.made[sc.Name] = sc

	return r.JetStream.CreateOrUpdateStream(ctx, sc)
}

// Provision builds the streams behind its buckets itself (bucketStream).
// Apart from the consumer limit they have to be what nats.go makes of the same
// bucket, or its KV client would not work on them as it does on its own.
func TestBucketStreamMatchesKeyValue(t *testing.T) {
	c, cfg, _ := connectTo(t, clustertest.Start(t, 1))

	for _, maxAge := range []time.Duration{time.Hour, 0} {
		rec := &recordJS{JetStream: c.js, made: map[string]jetstream.StreamConfig{}}
		prov := &Conn{nc: c.nc, js: rec, logger: c.logger, replicas: 1}

		if err := Provision(tctx(t, 30*time.Second), prov, cfg, maxAge); err != nil {
			t.Fatal(err)
		}

		for _, name := range cellStreams(cfg)[2:] {
			sc, ok := rec.made[name]
			if !ok {
				t.Fatalf("Provision did not make %s", name)
			}

			got := streamConfig(t, c, name)

			if err := c.js.DeleteStream(tctx(t, 10*time.Second), name); err != nil {
				t.Fatal(err)
			}

			_, err := c.js.CreateKeyValue(tctx(t, 10*time.Second), jetstream.KeyValueConfig{
				Bucket: strings.TrimPrefix(name, kvStreamPrefix), Description: sc.Description, History: 1,
				Storage: jetstream.FileStorage, Replicas: 1, TTL: sc.MaxAge, LimitMarkerTTL: sc.SubjectDeleteMarkerTTL,
			})
			if err != nil {
				t.Fatal(err)
			}

			want := streamConfig(t, c, name)
			want.MaxConsumers = streamMaxConsumers

			if g, w := fmt.Sprintf("%+v", got), fmt.Sprintf("%+v", want); g != w {
				t.Errorf("%s with max age %s:\n got %s\nwant %s", name, maxAge, g, w)
			}
		}
	}
}

// provisionJS answers AccountInfo itself when info or infoErr is set, and
// refuses the stream named refuse with refuseErr.
type provisionJS struct {
	jetstream.JetStream

	info      *jetstream.AccountInfo
	infoErr   error
	refuse    string
	refuseErr error
}

func (p *provisionJS) AccountInfo(ctx context.Context) (*jetstream.AccountInfo, error) {
	if p.info != nil || p.infoErr != nil {
		return p.info, p.infoErr
	}

	return p.JetStream.AccountInfo(ctx)
}

func (p *provisionJS) CreateOrUpdateStream(ctx context.Context, sc jetstream.StreamConfig) (jetstream.Stream, error) {
	if sc.Name == p.refuse {
		return nil, p.refuseErr
	}

	return p.JetStream.CreateOrUpdateStream(ctx, sc)
}

// Provision asks for limit markers itself since it stopped making its buckets
// through nats.go, which checked that the server knows them. One that does not
// ignores the setting, so Provision has to fail before it makes a bucket, and
// a bucket the server refuses for any reason but the consumer limit has to
// fail it too.
func TestProvisionBucketErrors(t *testing.T) {
	refused := &jetstream.APIError{Code: 500, ErrorCode: 10052, Description: "refused"}
	sessions := func(cfg Config) string { return kvStreamPrefix + cfg.SessionsBucket() }

	for _, tc := range []struct {
		name string
		js   func(Config) *provisionJS
		want error
	}{
		{"server before limit markers", func(Config) *provisionJS {
			return &provisionJS{info: &jetstream.AccountInfo{}}
		}, jetstream.ErrLimitMarkerTTLNotSupported},
		{"account info refused", func(Config) *provisionJS {
			return &provisionJS{infoErr: jetstream.ErrJetStreamNotEnabledForAccount}
		}, jetstream.ErrJetStreamNotEnabledForAccount},
		{"bucket refused", func(cfg Config) *provisionJS {
			return &provisionJS{refuse: sessions(cfg), refuseErr: refused}
		}, refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cfg, logs := connectTo(t, clustertest.Start(t, 1))

			js := tc.js(cfg)
			js.JetStream = c.js

			err := Provision(tctx(t, 30*time.Second), &Conn{nc: c.nc, js: js, logger: c.logger, replicas: 1}, cfg, time.Hour)
			if !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}

			if _, err := c.js.Stream(tctx(t, 10*time.Second), sessions(cfg)); !errors.Is(err, jetstream.ErrStreamNotFound) {
				t.Errorf("the sessions bucket was made anyway: %v", err)
			}

			if n := logs.count("NATS account limits"); n != 0 {
				t.Errorf("logged an account limit %d times for another error", n)
			}
		})
	}
}

func streamConfig(t *testing.T, c *Conn, name string) jetstream.StreamConfig {
	t.Helper()

	st, err := c.js.Stream(tctx(t, 10*time.Second), name)
	if err != nil {
		t.Fatal(err)
	}

	return st.CachedInfo().Config
}
