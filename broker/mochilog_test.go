package broker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	mochipackets "github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	mqtt "github.com/muonoai/tether/internal/mochi"

	"github.com/muonoai/tether/acl"
	"github.com/muonoai/tether/auth"
)

// logged is one record a captureHandler saw.
type logged struct {
	Level   slog.Level
	Message string
	Err     error
	Attrs   map[string]string
}

// captureLog is the store a captureHandler and its derived handlers share.
type captureLog struct {
	mu      sync.Mutex
	records []logged
}

func (c *captureLog) all() []logged {
	c.mu.Lock()
	defer c.mu.Unlock()

	return slices.Clone(c.records)
}

// captureHandler records every record at or above floor.
type captureHandler struct {
	log   *captureLog
	floor slog.Level
	attrs []slog.Attr
}

func newCapture(floor slog.Level) (*captureLog, *captureHandler) {
	c := &captureLog{}

	return c, &captureHandler{log: c, floor: floor}
}

func (h *captureHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= h.floor }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	rec := logged{Level: r.Level, Message: r.Message, Attrs: map[string]string{}}

	add := func(a slog.Attr) bool {
		if err, ok := a.Value.Any().(error); ok && a.Key == "error" {
			rec.Err = err
		}

		rec.Attrs[a.Key] = a.Value.String()

		return true
	}

	for _, a := range h.attrs {
		add(a)
	}

	r.Attrs(add)

	h.log.mu.Lock()
	h.log.records = append(h.log.records, rec)
	h.log.mu.Unlock()

	return nil
}

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &captureHandler{log: h.log, floor: h.floor, attrs: append(slices.Clone(h.attrs), attrs...)}
}

func (h *captureHandler) WithGroup(string) slog.Handler { return h }

// resetErr is what a read on a connection the peer reset returns.
func resetErr() error {
	return &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}
}

func TestMochiLoggerLowersConnectionEnds(t *testing.T) {
	ended := map[string]error{
		"eof before connect": fmt.Errorf("read connection: %w", io.EOF),
		"eof":                io.EOF,
		"unexpected eof":     io.ErrUnexpectedEOF,
		"reset":              resetErr(),
		"aborted":            &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNABORTED)},
		"broken pipe":        &net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", syscall.EPIPE)},
		"closed":             &net.OpError{Op: "read", Net: "tcp", Err: net.ErrClosed},
		"keepalive":          &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded},
		"mochi closed":       mqtt.ErrConnectionClosed,
	}

	for name, err := range ended {
		t.Run(name, func(t *testing.T) {
			c, h := newCapture(slog.LevelDebug)
			newMochiLogger(slog.New(h)).Warn("", "error", err)

			recs := c.all()
			require.Len(t, recs, 1)
			assert.Equal(t, slog.LevelDebug, recs[0].Level)
			assert.Equal(t, "mochi", recs[0].Attrs["component"])
			assert.Same(t, err, recs[0].Err)
		})
	}
}

func TestMochiLoggerDropsConnectionEndsWithoutDebug(t *testing.T) {
	c, h := newCapture(slog.LevelInfo)
	newMochiLogger(slog.New(h)).Warn("", "error", resetErr())

	assert.Empty(t, c.all())
}

func TestMochiLoggerKeepsOtherWarnings(t *testing.T) {
	cases := map[string]func(*slog.Logger){
		"refused connect": func(l *slog.Logger) { l.Warn("", "error", mochipackets.ErrBadUsernameOrPassword) },
		"protocol error": func(l *slog.Logger) {
			l.Warn("", "error", fmt.Errorf("read connection: %w", mochipackets.ErrProtocolViolation))
		},
		"other message":  func(l *slog.Logger) { l.Warn("error processing packet", "error", io.EOF) },
		"extra attrs":    func(l *slog.Logger) { l.Warn("", "error", io.EOF, "client", "c1") },
		"keepalive hint": func(l *slog.Logger) { l.Warn(mqtt.ErrMinimumKeepalive.Error(), "client", "c1") },
		"not an error":   func(l *slog.Logger) { l.Warn("", "error", "EOF") },
	}

	for name, logIt := range cases {
		t.Run(name, func(t *testing.T) {
			c, h := newCapture(slog.LevelDebug)
			logIt(newMochiLogger(slog.New(h)))

			recs := c.all()
			require.Len(t, recs, 1)
			assert.Equal(t, slog.LevelWarn, recs[0].Level)
		})
	}

	t.Run("error level", func(t *testing.T) {
		c, h := newCapture(slog.LevelDebug)
		newMochiLogger(slog.New(h)).Error("", "error", io.EOF)

		recs := c.all()
		require.Len(t, recs, 1)
		assert.Equal(t, slog.LevelError, recs[0].Level)
	})
}

// nopHandler takes every record and does nothing, so allocations measured
// through it are mochiHandler's own.
type nopHandler struct{}

func (nopHandler) Enabled(context.Context, slog.Level) bool  { return true }
func (nopHandler) Handle(context.Context, slog.Record) error { return nil }
func (h nopHandler) WithAttrs([]slog.Attr) slog.Handler      { return h }
func (h nopHandler) WithGroup(string) slog.Handler           { return h }

func TestMochiHandlerAllocatesNothing(t *testing.T) {
	h := mochiHandler{next: nopHandler{}}
	ctx := context.Background()

	records := map[string]slog.Record{
		"info":          slog.NewRecord(time.Time{}, slog.LevelInfo, "added hook", 0),
		"other warning": slog.NewRecord(time.Time{}, slog.LevelWarn, "error processing packet", 0),
		"refused":       slog.NewRecord(time.Time{}, slog.LevelWarn, "", 0),
		"reset":         slog.NewRecord(time.Time{}, slog.LevelWarn, "", 0),
	}

	refused := records["refused"]
	refused.Add("error", mochipackets.ErrBadUsernameOrPassword)
	records["refused"] = refused

	reset := records["reset"]
	reset.Add("error", resetErr())
	records["reset"] = reset

	for name, r := range records {
		allocs := testing.AllocsPerRun(100, func() { _ = h.Handle(ctx, r) })
		assert.Zero(t, allocs, name)
	}
}

// A client whose TCP connection is reset, or closed before CONNECT, no longer
// puts a Warn in the log; a refused CONNECT still does.
func TestBrokerConnectionEndsLogAtDebug(t *testing.T) {
	c, h := newCapture(slog.LevelDebug)

	b, err := New(testConfig(), Deps{
		Auth:   auth.NewStatic(nil),
		Perms:  fakePerms{rules: map[string]acl.Rules{}},
		Logger: slog.New(h),
	})
	require.NoError(t, err)
	require.NoError(t, b.Start(t.Context()))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()

		_ = b.Stop(ctx)
	})

	addr := b.Addr().String()

	eof, err := dial(t, addr)
	require.NoError(t, err)
	require.NoError(t, eof.Close())

	reset, err := dial(t, addr)
	require.NoError(t, err)

	tcp, ok := reset.(*net.TCPConn)
	require.True(t, ok)
	require.NoError(t, tcp.SetLinger(0))
	require.NoError(t, tcp.Close())

	_, err = connect311(t, addr, "c1", "nobody", nil)
	require.Error(t, err)

	listenerRecords := func() (debug []error, warn []error) {
		for _, r := range c.all() {
			if r.Message != "" || r.Attrs["component"] != "mochi" || r.Err == nil {
				continue
			}

			switch r.Level {
			case slog.LevelDebug:
				debug = append(debug, r.Err)
			case slog.LevelWarn:
				warn = append(warn, r.Err)
			}
		}

		return debug, warn
	}

	require.Eventually(t, func() bool {
		debug, warn := listenerRecords()

		return len(debug) >= 2 && len(warn) >= 1
	}, waitTimeout, 10*time.Millisecond)

	debug, warn := listenerRecords()

	assert.True(t, slices.ContainsFunc(debug, func(err error) bool { return errors.Is(err, io.EOF) }), "EOF at Debug: %v", debug)
	assert.True(t, slices.ContainsFunc(debug, func(err error) bool { return errors.Is(err, syscall.ECONNRESET) }), "reset at Debug: %v", debug)

	for _, err := range warn {
		assert.ErrorIs(t, err, mochipackets.ErrBadUsernameOrPassword, "only the refused CONNECT stays at Warn")
	}
}
