package cluster

import (
	"errors"
	"testing"
	"time"

	"github.com/muonoai/tether"
)

func TestLogPurgeTenant(t *testing.T) {
	logs := startLogs(t, 1)

	gone := mustAppend(t, logs[0], LogMessage{Tenant: "t1", Topic: "a/b", Payload: []byte("x")})
	dollar := mustAppend(t, logs[0], LogMessage{Tenant: "t1", Topic: "$x/y", Payload: []byte("d")})
	kept := mustAppend(t, logs[0], LogMessage{Tenant: "t2", Topic: "a/b", Payload: []byte("y")})

	if err := logs[0].PurgeTenant(tctx(t, 10*time.Second), "t1"); err != nil {
		t.Fatal(err)
	}

	for _, seq := range []uint64{gone, dollar} {
		if _, err := logs[0].Get(tctx(t, 10*time.Second), "t1", seq); !errors.Is(err, tether.ErrNotFound) {
			t.Fatalf("seq %d of the purged tenant: %v", seq, err)
		}
	}

	m, err := logs[0].Get(tctx(t, 10*time.Second), "t2", kept)
	if err != nil || string(m.Payload) != "y" {
		t.Fatalf("the other tenant's message: %+v %v", m, err)
	}

	// The log goes on past the purge.
	next := mustAppend(t, logs[0], LogMessage{Tenant: "t1", Topic: "a/b", Payload: []byte("z")})
	if next <= kept {
		t.Fatalf("sequence went back: %d after %d", next, kept)
	}

	if err := logs[0].PurgeTenant(tctx(t, 10*time.Second), ""); !errors.Is(err, tether.ErrInvalidInput) {
		t.Fatalf("empty tenant: %v", err)
	}
}
