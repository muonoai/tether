package extension

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xraph/trove"
	"github.com/xraph/trove/driver"
	"github.com/xraph/trove/drivers/memdriver"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/broker"
)

func testTrove(t *testing.T) *trove.Trove {
	t.Helper()

	drv := memdriver.New()
	require.NoError(t, drv.Open(t.Context(), "mem://"))

	tr, err := trove.Open(drv)
	require.NoError(t, err)

	t.Cleanup(func() { _ = tr.Close(context.Background()) })

	require.NoError(t, tr.CreateBucket(t.Context(), DefaultClaimBucket))

	return tr
}

func testClaimKey(t *testing.T) string {
	t.Helper()

	key := make([]byte, claimKeyLen)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return base64.StdEncoding.EncodeToString(key)
}

// raw reads what trove holds under key, past no middleware of ours.
func raw(t *testing.T, tr *trove.Trove, key string) []byte {
	t.Helper()

	obj, err := tr.Get(t.Context(), DefaultClaimBucket, key)
	require.NoError(t, err)

	defer func() { _ = obj.Close() }()

	data, err := io.ReadAll(obj)
	require.NoError(t, err)

	return data
}

// A payload comes back as it went in. Trove holds it compressed and sealed:
// smaller than the payload, without its bytes, and under a key of its
// tenant's that another tenant's cannot open.
func TestTroveClaimsRoundTrip(t *testing.T) {
	tr := testTrove(t)

	s, err := newTroveClaims(tr, ClaimCheckConfig{Enabled: true, EncryptionKey: testClaimKey(t)})
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("temperature=21.5;"), 40000)
	key := "log/2026120712/ttnt_a/ONE"

	require.NoError(t, s.Put(t.Context(), "ttnt_a", key, payload))

	got, err := s.Get(t.Context(), "ttnt_a", key)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	stored := raw(t, tr, key)
	require.Less(t, len(stored), len(payload)/10, "not compressed")
	require.False(t, bytes.Contains(stored, []byte("temperature")), "not encrypted")

	_, err = s.Get(t.Context(), "ttnt_b", key)
	require.Error(t, err, "another tenant's key opened the payload")

	_, err = s.Get(t.Context(), "ttnt_a", "log/2026120712/ttnt_a/MISSING")
	require.ErrorIs(t, err, tether.ErrNotFound)

	// A node with another master key cannot read it either.
	other, err := newTroveClaims(tr, ClaimCheckConfig{Enabled: true, EncryptionKey: testClaimKey(t)})
	require.NoError(t, err)

	_, err = other.Get(t.Context(), "ttnt_a", key)
	require.Error(t, err)
}

// With both turned off the payload is stored as it is.
func TestTroveClaimsPlain(t *testing.T) {
	tr := testTrove(t)

	s, err := newTroveClaims(tr, ClaimCheckConfig{Enabled: true, DisableEncryption: true, DisableCompression: true})
	require.NoError(t, err)

	payload := bytes.Repeat([]byte("x"), 5000)
	require.NoError(t, s.Put(t.Context(), "ttnt_a", "ret/ttnt_a/ONE", payload))
	require.Equal(t, payload, raw(t, tr, "ret/ttnt_a/ONE"))
}

// List walks every page, Dirs folds at the next "/", and Delete takes a key
// whether or not it is there.
func TestTroveClaimsListing(t *testing.T) {
	tr := testTrove(t)

	s, err := newTroveClaims(tr, ClaimCheckConfig{Enabled: true, DisableEncryption: true})
	require.NoError(t, err)

	want := make([]string, 0, 2*(claimListPage+5))

	for _, hour := range []string{"2026120710", "2026120711"} {
		for i := range claimListPage + 5 {
			key := "log/" + hour + "/ttnt_a/" + base64.RawURLEncoding.EncodeToString([]byte{byte(i >> 8), byte(i)})
			want = append(want, key)

			require.NoError(t, s.Put(t.Context(), "ttnt_a", key, []byte("p")))
		}
	}

	require.NoError(t, s.Put(t.Context(), "ttnt_a", "ret/ttnt_a/R", []byte("p")))

	dirs, err := s.Dirs(t.Context(), "log/")
	require.NoError(t, err)
	require.Equal(t, []string{"log/2026120710/", "log/2026120711/"}, dirs)

	var got []string

	require.NoError(t, s.List(t.Context(), "log/", func(o broker.ClaimObject) error {
		require.WithinDuration(t, time.Now(), o.Modified, time.Minute)

		got = append(got, o.Key)

		return nil
	}))
	require.ElementsMatch(t, want, got)

	stop := errors.New("stop")
	require.ErrorIs(t, s.List(t.Context(), "log/", func(broker.ClaimObject) error { return stop }), stop)

	require.NoError(t, s.Delete(t.Context(), "ret/ttnt_a/R"))
	require.NoError(t, s.Delete(t.Context(), "ret/ttnt_a/R"))

	_, err = s.Get(t.Context(), "ttnt_a", "ret/ttnt_a/R")
	require.ErrorIs(t, err, tether.ErrNotFound)
}

func TestClaimCheckConfigValidate(t *testing.T) {
	key := testClaimKey(t)

	cases := []struct {
		name    string
		cfg     ClaimCheckConfig
		cluster bool
		ok      bool
	}{
		{"off", ClaimCheckConfig{}, false, true},
		{"on", ClaimCheckConfig{Enabled: true, EncryptionKey: key}, true, true},
		{"no cluster", ClaimCheckConfig{Enabled: true, EncryptionKey: key}, false, false},
		{"no key", ClaimCheckConfig{Enabled: true}, true, false},
		{"short key", ClaimCheckConfig{Enabled: true, EncryptionKey: base64.StdEncoding.EncodeToString([]byte("short"))}, true, false},
		{"not base64", ClaimCheckConfig{Enabled: true, EncryptionKey: "%%%"}, true, false},
		{"plaintext", ClaimCheckConfig{Enabled: true, DisableEncryption: true}, true, true},
		{"negative threshold", ClaimCheckConfig{Enabled: true, DisableEncryption: true, Threshold: -1}, true, false},
	}

	for _, tc := range cases {
		err := tc.cfg.Validate(tc.cluster)
		if tc.ok {
			require.NoError(t, err, tc.name)
		} else {
			require.Error(t, err, tc.name)
		}
	}
}

// noCreate is a store whose role may use buckets but not create them, the way
// S3 answers a CreateBucket without s3:CreateBucket: access denied, whether or
// not the bucket is there.
type noCreate struct{ *memdriver.MemDriver }

func (noCreate) CreateBucket(context.Context, string, ...driver.BucketOption) error {
	return trove.ErrPermissionDenied
}

// A bucket the role can't create but can list is fine. One it can't create
// and that isn't there fails Start, naming the bucket.
func TestClaimBucketWithoutCreate(t *testing.T) {
	mem := memdriver.New()
	require.NoError(t, mem.Open(t.Context(), "mem://"))

	tr, err := trove.Open(noCreate{mem})
	require.NoError(t, err)

	t.Cleanup(func() { _ = tr.Close(context.Background()) })

	s, err := newTroveClaims(tr, ClaimCheckConfig{Enabled: true, DisableEncryption: true, Bucket: "made-by-ops"})
	require.NoError(t, err)

	err = s.ensureBucket(t.Context())
	require.ErrorIs(t, err, trove.ErrPermissionDenied)
	require.Contains(t, err.Error(), `"made-by-ops"`)

	require.NoError(t, mem.CreateBucket(t.Context(), "made-by-ops"))
	require.NoError(t, s.ensureBucket(t.Context()))
	require.NoError(t, s.Put(t.Context(), "ttnt_a", "ret/ttnt_a/R", []byte("p")))
}
