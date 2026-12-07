package cluster

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/muonoai/tether"
)

var testClaim = Claim{Key: "log/2026120712/ttnt_x/ABC", Size: 4096, Sum: strings.Repeat("ab", 32)}

// A claim travels in its own headers and comes back as it went; the entry
// carries no payload.
func TestClaimLogRoundTrip(t *testing.T) {
	msg := LogMessage{Tenant: testTenant, Topic: "a/b", QoS: 1, Claim: testClaim, PublishedAt: time.Unix(0, 42).UTC()}

	m, err := encodeLogMessage(msg)
	if err != nil {
		t.Fatal(err)
	}

	if len(m.Data) != 0 || m.Header.Get(hdrClaimKey) != testClaim.Key {
		t.Fatalf("encoded data %d bytes, claim header %q", len(m.Data), m.Header.Get(hdrClaimKey))
	}

	got, err := decodeLogMessage(m.Subject, m.Header, m.Data)
	if err != nil {
		t.Fatal(err)
	}

	if !reflect.DeepEqual(got.Claim, testClaim) || len(got.Payload) != 0 {
		t.Fatalf("decoded claim %+v, payload %q", got.Claim, got.Payload)
	}

	// An ordinary entry has no claim.
	m, err = encodeLogMessage(LogMessage{Tenant: testTenant, Topic: "a/b", QoS: 1, Payload: []byte("x")})
	if err != nil {
		t.Fatal(err)
	}

	if got, err := decodeLogMessage(m.Subject, m.Header, m.Data); err != nil || !got.Claim.IsZero() {
		t.Fatalf("plain entry decoded to claim %+v, err %v", got.Claim, err)
	}
}

// A claim beside a payload, or one that cannot travel, is refused before
// anything is sent; a malformed claim header fails the decode.
func TestClaimLogRefused(t *testing.T) {
	cases := map[string]LogMessage{
		"payload too": {Payload: []byte("x"), Claim: testClaim},
		"bad key":     {Claim: Claim{Key: "a\nb", Sum: testClaim.Sum}},
		"bad size":    {Claim: Claim{Key: "k", Size: -1, Sum: testClaim.Sum}},
		"bad sum":     {Claim: Claim{Key: "k", Sum: "XYZ"}},
		"upper sum":   {Claim: Claim{Key: "k", Sum: strings.Repeat("AB", 32)}},
	}

	for name, msg := range cases {
		msg.Tenant, msg.Topic, msg.QoS = testTenant, "a/b", 1

		if _, err := encodeLogMessage(msg); !errors.Is(err, tether.ErrInvalidInput) {
			t.Errorf("%s: err = %v, want ErrInvalidInput", name, err)
		}
	}

	m, err := encodeLogMessage(LogMessage{Tenant: testTenant, Topic: "a/b", QoS: 1, Claim: testClaim})
	if err != nil {
		t.Fatal(err)
	}

	m.Header.Set(hdrClaimSize, "many")

	if _, err := decodeLogMessage(m.Subject, m.Header, m.Data); err == nil {
		t.Fatal("a bad claim size decoded")
	}
}

// A retained value can hold a claim instead of a payload: Put stores it
// rather than deleting the topic, and Load and Watch give it back.
func TestRetainedClaim(t *testing.T) {
	cell := startRetained(t, 2)
	a, b := cell[0], cell[1]
	ctx := tctx(t, 60*time.Second)

	if err := a.Put(ctx, testTenant, "big/one", LogMessage{QoS: 1, Claim: testClaim}, 0); err != nil {
		t.Fatal(err)
	}

	got := mustLoad(t, b, testTenant)
	if len(got) != 1 || !reflect.DeepEqual(got[0].Claim, testClaim) || len(got[0].Payload) != 0 {
		t.Fatalf("Load = %+v, want one claim-checked message", got)
	}

	if err := a.Check(LogMessage{QoS: 1, Claim: testClaim}); err != nil {
		t.Fatalf("Check of a claim-checked message: %v", err)
	}

	err := a.Put(ctx, testTenant, "big/two", LogMessage{QoS: 1, Payload: []byte("x"), Claim: testClaim}, 0)
	if !errors.Is(err, tether.ErrInvalidInput) {
		t.Fatalf("Put of a claim beside a payload: err = %v, want ErrInvalidInput", err)
	}
}
