package cluster

import (
	"bytes"
	"cmp"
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

				checkMaxConsumers(t, c, cfg, 1_000_000) // README names the number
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
		cursorsAge := cmp.Or(maxAge, DefaultLogMaxAge)

		if err := Provision(tctx(t, 30*time.Second), prov, cfg, maxAge); err != nil {
			t.Fatal(err)
		}

		for _, name := range cellStreams(cfg)[2:] {
			sc, ok := rec.made[name]
			if !ok {
				t.Fatalf("Provision did not make %s", name)
			}

			// The comparison below takes these from the config it checks.
			wantAge := time.Duration(0)
			if name == kvStreamPrefix+cfg.CursorsBucket() {
				wantAge = cursorsAge
			}

			if sc.Description == "" || sc.Replicas != 1 || sc.MaxAge != wantAge {
				t.Errorf("%s: description %q, %d replicas, max age %s, want one, 1 and %s", name, sc.Description, sc.Replicas, sc.MaxAge, wantAge)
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

// provisionJS stands in for a server that answers Provision differently from
// the test's own. Each hook is optional: accountInfo replaces the account
// info, and before runs ahead of a create or update and fails it by returning
// an error.
type provisionJS struct {
	jetstream.JetStream

	accountInfo func() (*jetstream.AccountInfo, error)
	before      func(jetstream.StreamConfig) error
}

func (p *provisionJS) AccountInfo(ctx context.Context) (*jetstream.AccountInfo, error) {
	if p.accountInfo != nil {
		return p.accountInfo()
	}

	return p.JetStream.AccountInfo(ctx)
}

func (p *provisionJS) CreateOrUpdateStream(ctx context.Context, sc jetstream.StreamConfig) (jetstream.Stream, error) {
	if p.before != nil {
		if err := p.before(sc); err != nil {
			return nil, err
		}
	}

	return p.JetStream.CreateOrUpdateStream(ctx, sc)
}

// on is c with js in place of its JetStream.
func (p *provisionJS) on(c *Conn) *Conn {
	p.JetStream = c.js

	return &Conn{nc: c.nc, js: p, logger: c.logger, replicas: 1}
}

// apiLevel answers the account info of a server at the given API level.
func apiLevel(n int) func() (*jetstream.AccountInfo, error) {
	return func() (*jetstream.AccountInfo, error) {
		return &jetstream.AccountInfo{API: jetstream.APIStats{Level: n}}, nil
	}
}

// refuseLimitChange is what nats-server 2.11 and early 2.12 do: they refuse a
// new consumer limit on a stream that exists.
func refuseLimitChange(t *testing.T, c *Conn) func(jetstream.StreamConfig) error {
	return func(sc jetstream.StreamConfig) error {
		st, err := c.js.Stream(tctx(t, 10*time.Second), sc.Name)
		if err == nil && st.CachedInfo().Config.MaxConsumers != sc.MaxConsumers {
			return &jetstream.APIError{Code: 500, ErrorCode: codeInvalidConfig, Description: "stream configuration update can not change MaxConsumers"}
		}

		return nil
	}
}

// nats-server 2.11 and early 2.12 refuse to change the consumer limit of an
// existing stream. Provision sets none before 2.14, so a node starts on a cell an earlier
// release made, and the earlier release starts on one this release made. A
// limit that is there already (the servers of a NATS cluster being upgraded
// take turns to lead) is kept.
func TestProvisionOnServerWithFixedConsumerLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		level int
		have  int // the limit of the existing streams, 0 for a fresh cell
		want  int
	}{
		{"fresh cell on 2.11", 1, 0, -1},
		{"fresh cell on 2.12", 2, 0, -1},
		{"cell of an earlier release", 2, -1, -1},
		{"cell that has the limit", 2, streamMaxConsumers, streamMaxConsumers},
		{"leader changed after it answered", apiLevelConsumerLimit, -1, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cfg, logs := connectTo(t, clustertest.Start(t, 1))

			if tc.have != 0 {
				if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
					t.Fatal(err)
				}

				setMaxConsumers(t, c, cfg, tc.have)
			}

			js := &provisionJS{accountInfo: apiLevel(tc.level), before: refuseLimitChange(t, c)}

			if err := Provision(tctx(t, 30*time.Second), js.on(c), cfg, time.Hour); err != nil {
				t.Fatal(err)
			}

			checkMaxConsumers(t, c, cfg, tc.want)

			if n := logs.count("NATS account limits"); n != 0 {
				t.Errorf("logged an account limit %d times without one", n)
			}
		})
	}
}

// Provision checks for limit markers itself, since it does not make its
// buckets through nats.go, which would. A server that does not know them
// ignores the setting, so Provision has to fail before it makes anything. A
// stream or bucket that is refused for good fails it too.
func TestProvisionErrors(t *testing.T) {
	refused := &jetstream.APIError{Code: 500, ErrorCode: 10047, Description: "refused"}
	invalid := &jetstream.APIError{Code: 500, ErrorCode: codeInvalidConfig, Description: "invalid"}

	refuse := func(name string, err error) func(jetstream.StreamConfig) error {
		return func(sc jetstream.StreamConfig) error {
			if sc.Name == name {
				return err
			}

			return nil
		}
	}

	cfg := DefaultConfig()
	cfg.Cell = "c1" // as connectTo has it
	sessions := kvStreamPrefix + cfg.SessionsBucket()

	for _, tc := range []struct {
		name    string
		js      *provisionJS
		want    error
		missing string // the first stream that must not be there
	}{
		{"server before limit markers", &provisionJS{accountInfo: apiLevel(0)}, jetstream.ErrLimitMarkerTTLNotSupported, cfg.LogStream()},
		{"account info refused", &provisionJS{accountInfo: func() (*jetstream.AccountInfo, error) {
			return nil, jetstream.ErrJetStreamNotEnabledForAccount
		}}, jetstream.ErrJetStreamNotEnabledForAccount, cfg.LogStream()},
		{"stream refused", &provisionJS{before: refuse(cfg.LogStream(), refused)}, refused, cfg.LogStream()},
		{"bucket refused", &provisionJS{before: refuse(sessions, refused)}, refused, sessions},
		{"config invalid for a stream that is not there", &provisionJS{before: refuse(sessions, invalid)}, invalid, sessions},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, cfg, logs := connectTo(t, clustertest.Start(t, 1))

			if err := Provision(tctx(t, 30*time.Second), tc.js.on(c), cfg, time.Hour); !errors.Is(err, tc.want) {
				t.Fatalf("want %v, got %v", tc.want, err)
			}

			if _, err := c.js.Stream(tctx(t, 10*time.Second), tc.missing); !errors.Is(err, jetstream.ErrStreamNotFound) {
				t.Errorf("%s was made anyway: %v", tc.missing, err)
			}

			if n := logs.count("NATS account limits"); n != 0 {
				t.Errorf("logged an account limit %d times for another error", n)
			}
		})
	}

	// The limit is not what makes this one invalid, so trying the stream's own
	// limit would only send the same config again.
	t.Run("config invalid for another reason", func(t *testing.T) {
		c, cfg, _ := connectTo(t, clustertest.Start(t, 1))

		if err := Provision(tctx(t, 30*time.Second), c, cfg, time.Hour); err != nil {
			t.Fatal(err)
		}

		tries := 0
		js := &provisionJS{before: func(jetstream.StreamConfig) error {
			tries++

			return invalid
		}}

		if err := Provision(tctx(t, 30*time.Second), js.on(c), cfg, time.Hour); !errors.Is(err, invalid) || tries != 1 {
			t.Fatalf("want %v after one try, got %v after %d", invalid, err, tries)
		}
	})
}

// Every request Provision makes on its way to a stream is sent again when
// nobody answers it, the ones after a refusal included, and a create that
// loses to a node asking for another config is sent again as an update.
func TestProvisionRetries(t *testing.T) {
	limitErr := &jetstream.APIError{Code: 400, ErrorCode: jetstream.JSErrCodeMaximumConsumersLimit, Description: "maximum consumers limit reached"}

	t.Run("account info", func(t *testing.T) {
		c, cfg, _ := connectTo(t, clustertest.Start(t, 1))
		tries := 0
		js := &provisionJS{accountInfo: func() (*jetstream.AccountInfo, error) {
			if tries++; tries == 1 {
				return nil, context.DeadlineExceeded
			}

			return c.js.AccountInfo(tctx(t, 10*time.Second))
		}}

		if err := Provision(tctx(t, 30*time.Second), js.on(c), cfg, time.Hour); err != nil {
			t.Fatal(err)
		}

		checkMaxConsumers(t, c, cfg, streamMaxConsumers)
	})

	t.Run("without a limit", func(t *testing.T) {
		c, cfg, _ := connectTo(t, clustertest.Start(t, 1))
		dropped := false
		js := &provisionJS{before: func(sc jetstream.StreamConfig) error {
			if sc.MaxConsumers != -1 {
				return limitErr
			}

			if !dropped {
				dropped = true

				return context.DeadlineExceeded
			}

			return nil
		}}

		if err := Provision(tctx(t, 30*time.Second), js.on(c), cfg, time.Hour); err != nil {
			t.Fatal(err)
		}

		checkMaxConsumers(t, c, cfg, -1)
	})

	t.Run("name in use", func(t *testing.T) {
		c, cfg, _ := connectTo(t, clustertest.Start(t, 1))
		lost := map[string]bool{}
		js := &provisionJS{before: func(sc jetstream.StreamConfig) error {
			if lost[sc.Name] {
				return nil
			}

			lost[sc.Name] = true
			sc.MaxConsumers = -1

			if _, err := c.js.CreateStream(tctx(t, 10*time.Second), sc); err != nil {
				return err
			}

			return jetstream.ErrStreamNameAlreadyInUse
		}}

		if err := Provision(tctx(t, 30*time.Second), js.on(c), cfg, time.Hour); err != nil {
			t.Fatal(err)
		}

		checkMaxConsumers(t, c, cfg, streamMaxConsumers)
	})

	t.Run("name in use until ctx ends", func(t *testing.T) {
		c, cfg, _ := connectTo(t, clustertest.Start(t, 1))
		js := &provisionJS{before: func(jetstream.StreamConfig) error { return jetstream.ErrStreamNameAlreadyInUse }}

		if err := Provision(tctx(t, time.Second), js.on(c), cfg, time.Hour); !errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
			t.Fatalf("want ErrStreamNameAlreadyInUse, got %v", err)
		}
	})
}

// A stream at its limit is logged once a minute, however many clients come
// back meanwhile, and again after that.
func TestConsumerLimitLogInterval(t *testing.T) {
	logs := &logBuffer{}
	c := &Conn{logger: slog.New(slog.NewTextHandler(logs, nil))}

	for i, step := range []struct {
		ago  time.Duration // since the last log line, 0 for never
		want int
	}{{0, 1}, {50 * time.Second, 1}, {time.Minute, 2}} {
		if step.ago != 0 {
			c.limitLogged.Store(time.Now().Add(-step.ago).UnixNano())
		}

		for range 3 {
			if err := c.consumerLimit("read", "S", errors.New("full")); !errors.Is(err, ErrConsumerLimit) {
				t.Fatalf("want ErrConsumerLimit, got %v", err)
			}
		}

		if n := logs.count("level=ERROR", "stream=S"); n != step.want {
			t.Errorf("step %d: logged %d times, want %d", i, n, step.want)
		}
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
