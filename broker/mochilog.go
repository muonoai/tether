package broker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"syscall"

	mqtt "github.com/muonoai/tether/internal/mochi"
)

// newMochiLogger returns the logger mochi gets: log, with the warning mochi's
// listeners write for every connection that simply ended moved down to Debug.
//
// Mochi v2.7.9's net and websocket listeners log Warn("", "error", err)
// whenever the connection's handler returns an error, and a client that
// drops its TCP connection, or whose keepalive runs out, ends it with one.
// In a reconnect storm that was one synchronous Warn write per client,
// serialized behind the log writer's lock on every node. For a client that got
// past CONNECT mochi also logs the same error at Debug as "client
// disconnected", so the listener's line was only ever a louder repeat.
func newMochiLogger(log *slog.Logger) *slog.Logger {
	return slog.New(mochiHandler{next: log.Handler()}).With(slog.String("component", "mochi"))
}

// mochiHandler passes every record on to next unchanged, except the
// listener's warning for a connection that ended normally (see
// connectionEnded), which it passes on at Debug, or drops when next does not
// take Debug.
type mochiHandler struct {
	next slog.Handler
}

// Enabled implements slog.Handler.
func (h mochiHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

// Handle implements slog.Handler. Anything but a Warn with an empty message
// costs two comparisons and goes straight through.
func (h mochiHandler) Handle(ctx context.Context, r slog.Record) error {
	if r.Level == slog.LevelWarn && r.Message == "" && connectionEnded(r) {
		if !h.next.Enabled(ctx, slog.LevelDebug) {
			return nil
		}

		r.Level = slog.LevelDebug
	}

	return h.next.Handle(ctx, r)
}

// WithAttrs implements slog.Handler.
func (h mochiHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return mochiHandler{next: h.next.WithAttrs(attrs)}
}

// WithGroup implements slog.Handler.
func (h mochiHandler) WithGroup(name string) slog.Handler {
	return mochiHandler{next: h.next.WithGroup(name)}
}

// connectionEnded reports whether r is the listener's record for a
// connection that ended the ordinary way: its only attribute is "error" and
// that error is one of endedErrors, however wrapped (mochi wraps a failure
// before CONNECT as "read connection: %w").
func connectionEnded(r slog.Record) bool {
	if r.NumAttrs() != 1 {
		return false
	}

	var err error

	r.Attrs(func(a slog.Attr) bool {
		if e, ok := a.Value.Any().(error); ok && a.Key == "error" {
			err = e
		}

		return false
	})

	if err == nil {
		return false
	}

	for _, target := range endedErrors {
		if errors.Is(err, target) {
			return true
		}
	}

	return false
}

// endedErrors are the errors a connection ends with when the client went
// away: it closed the connection (EOF, mid-packet too), the network reset or
// aborted it, a write found it broken, the keepalive deadline passed with
// nothing read, or tether or mochi had already closed it (a takeover, a
// kick, Stop). A refused CONNECT, a protocol error and every other mochi
// warning keep their level.
var endedErrors = []error{
	io.EOF,
	io.ErrUnexpectedEOF,
	net.ErrClosed,
	os.ErrDeadlineExceeded,
	syscall.ECONNRESET,
	syscall.ECONNABORTED,
	syscall.EPIPE,
	mqtt.ErrConnectionClosed,
}
