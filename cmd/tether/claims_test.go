package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/xraph/trove"
	"github.com/xraph/trove/driver"
	"github.com/xraph/trove/drivers/s3driver"

	"github.com/muonoai/tether/extension"
)

// testClaimKey is a fresh master key in the form the config takes.
func testClaimKey(t *testing.T) string {
	t.Helper()

	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return base64.StdEncoding.EncodeToString(key)
}

// claimConfig is testConfig as a one-node embedded cell with the claim-check
// on, a 1 KiB threshold and the store at dsn.
func claimConfig(t *testing.T, dsn string) config {
	t.Helper()

	cfg := testConfig(t)
	cfg.Tether.Cluster.Enabled = true
	cfg.Tether.Cluster.Cell = "claims"
	cfg.Tether.Cluster.Embedded.StoreDir = filepath.Join(t.TempDir(), "nats")
	require.NoError(t, applyCluster(&cfg, "", "n1"))

	cfg.Tether.ClaimCheck = extension.ClaimCheckConfig{
		Enabled:       true,
		Threshold:     1024,
		EncryptionKey: testClaimKey(t),
	}
	cfg.Server.ClaimStore.DSN = dsn

	return cfg
}

// The claim-check settings are checked before anything opens: it needs the
// cell, a key and a store, the store is s3, file or local, an s3 DSN names
// exactly one bucket and the claim-check's bucket can't name another, and no
// error repeats the DSN's secret.
func TestClaimStoreConfig(t *testing.T) {
	const secret = "SUPERSECRETKEY"

	base := func() config {
		cfg := defaultConfig()
		cfg.Tether.Cluster.Enabled = true
		cfg.Tether.ClaimCheck = extension.ClaimCheckConfig{Enabled: true, EncryptionKey: testClaimKey(t)}

		return cfg
	}

	cases := []struct {
		name   string
		edit   func(*config)
		want   string // "" means valid
		bucket string // the bucket a valid one uses
	}{
		{"off needs nothing", func(c *config) { c.Tether.ClaimCheck = extension.ClaimCheckConfig{} }, "", ""},
		{"off ignores a DSN", func(c *config) {
			c.Tether.ClaimCheck = extension.ClaimCheckConfig{}
			c.Server.ClaimStore.DSN = "ftp://nope"
		}, "", ""},
		{"no store", func(*config) {}, claimStoreDSNEnv, ""},
		{"no cell", func(c *config) {
			c.Tether.Cluster.Enabled = false
			c.Server.ClaimStore.DSN = "s3://us-east-1/b"
		}, "cluster.enabled", ""},
		{"no key", func(c *config) {
			c.Tether.ClaimCheck.EncryptionKey = ""
			c.Server.ClaimStore.DSN = "s3://us-east-1/b"
		}, "encryption_key", ""},
		{"s3", func(c *config) { c.Server.ClaimStore.DSN = "s3://us-east-1/payloads" }, "", "payloads"},
		{"s3 with a key and an endpoint", func(c *config) {
			c.Server.ClaimStore.DSN = "s3://AKIA:" + secret + "@us-east-1/payloads?endpoint=http://minio:9000&path_style=true"
		}, "", "payloads"},
		{"s3 with the same bucket twice", func(c *config) {
			c.Server.ClaimStore.DSN = "s3://us-east-1/payloads"
			c.Tether.ClaimCheck.Bucket = "payloads"
		}, "", "payloads"},
		{"s3 with another bucket", func(c *config) {
			c.Server.ClaimStore.DSN = "s3://AKIA:" + secret + "@us-east-1/payloads"
			c.Tether.ClaimCheck.Bucket = "other"
		}, "not the bucket", ""},
		{"s3 without a bucket", func(c *config) { c.Server.ClaimStore.DSN = "s3://AKIA:" + secret + "@us-east-1" }, "one bucket", ""},
		{"s3 with a prefix", func(c *config) { c.Server.ClaimStore.DSN = "s3://us-east-1/payloads/tether" }, "one bucket", ""},
		{"file", func(c *config) { c.Server.ClaimStore.DSN = "file:///var/lib/tether/claims" }, "", ""},
		{"file keeps its bucket", func(c *config) {
			c.Server.ClaimStore.DSN = "file:///var/lib/tether/claims"
			c.Tether.ClaimCheck.Bucket = "mine"
		}, "", "mine"},
		{"file relative", func(c *config) { c.Server.ClaimStore.DSN = "file://./claims" }, "local://", ""},
		{"local relative", func(c *config) { c.Server.ClaimStore.DSN = "local://./data/claims" }, "", ""},
		{"another scheme", func(c *config) { c.Server.ClaimStore.DSN = "gcs://AKIA:" + secret + "@bucket" }, "not supported", ""},
		{"malformed", func(c *config) { c.Server.ClaimStore.DSN = "s3://AKIA:" + secret + "%zz@us-east-1/b" }, "percent-escape", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := base()
			tc.edit(&cfg)

			parsed, err := cfg.claimStore()
			if tc.want != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.want)
				assert.NotContains(t, err.Error(), secret)

				return
			}

			require.NoError(t, err)

			if !cfg.Tether.ClaimCheck.Enabled {
				assert.Nil(t, parsed)

				return
			}

			require.NotNil(t, parsed)
			assert.Equal(t, tc.bucket, claimBucket(parsed, cfg.Tether.ClaimCheck.Bucket))
		})
	}
}

// TETHER_CLAIM_STORE_DSN and TETHER_CLAIM_KEY win over the file, and run
// refuses the claim-check without a store before anything starts.
func TestClaimEnvWins(t *testing.T) {
	cfg := defaultConfig()
	cfg.Tether.Cluster.Enabled = true
	cfg.Tether.ClaimCheck.Enabled = true
	cfg.Tether.ClaimCheck.EncryptionKey = "not a key"
	cfg.Server.ClaimStore.DSN = "s3://us-east-1/from-file"

	key := testClaimKey(t)
	require.NoError(t, applyClaims(&cfg, " s3://us-east-1/from-env\n", key+"\n"))
	assert.Equal(t, "s3://us-east-1/from-env", cfg.Server.ClaimStore.DSN)
	assert.Equal(t, key, cfg.Tether.ClaimCheck.EncryptionKey)

	// Empty variables leave the file alone.
	require.NoError(t, applyClaims(&cfg, "", ""))
	assert.Equal(t, "s3://us-east-1/from-env", cfg.Server.ClaimStore.DSN)

	path := filepath.Join(t.TempDir(), "tether.yaml")
	yaml := "tether:\n  cluster:\n    enabled: true\n    cell: c1\n  claim_check:\n    enabled: true\n    disable_encryption: true\n"
	require.NoError(t, os.WriteFile(path, []byte(yaml), 0o600))

	env := map[string]string{adminTokenEnv: testToken}
	err := run([]string{"--config", path}, func(k string) string { return env[k] }, io.Discard, io.Discard)
	require.Error(t, err)
	assert.Contains(t, err.Error(), claimStoreDSNEnv)
}

// roundTrip publishes a payload over the threshold on a one-node cell and
// checks the subscriber gets it whole.
func roundTrip(t *testing.T, s *started) string {
	t.Helper()

	tid := s.tenant(t)
	s.role(t, tid, "sensor", []string{"sensors/%c/up"}, []string{"sensors/%c/#"})
	user, pass := s.device(t, tid, "camera", "sensor")

	msgs := make(chan [2]string, 4)
	c := s.dial(t, s.ext.Broker().Addr().String(), "cam-1", user, pass)

	payload := strings.Repeat("frame-0042;", 6000) // 66 KB, past the 1 KiB threshold

	subscribe(t, c, "sensors/cam-1/#", msgs)
	publish(t, c, "sensors/cam-1/up", payload)

	select {
	case m := <-msgs:
		assert.Equal(t, "sensors/cam-1/up", m[0])
		assert.Equal(t, payload, m[1], "the subscriber gets the payload that was published")
	case <-time.After(waitTimeout):
		require.FailNow(t, "no message received")
	}

	return payload
}

// On a local store the binary boots a one-node cell with the claim-check on,
// a large payload makes the round trip, and what sits on disk is the
// payload compressed and sealed, under the bucket the config names.
func TestBinaryClaimCheckLocal(t *testing.T) {
	root := filepath.Join(t.TempDir(), "claims")
	cfg := claimConfig(t, "file://"+root)
	cfg.Tether.ClaimCheck.Bucket = "payloads"

	s := start(t, cfg, testToken, false)
	payload := roundTrip(t, s)

	var objects []string

	require.NoError(t, filepath.WalkDir(filepath.Join(root, "payloads", "log"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasSuffix(p, ".meta.json") {
			return err
		}

		objects = append(objects, p)

		return nil
	}))
	require.Len(t, objects, 1, "one log payload in the store")

	stored, err := os.ReadFile(objects[0])
	require.NoError(t, err)
	assert.Less(t, len(stored), len(payload)/10, "compressed")
	assert.NotContains(t, string(stored), "frame-0042", "encrypted")
}

// s3TestEnv names the variable that holds an S3 DSN for TestBinaryClaimCheckS3,
// MinIO in practice:
//
//	s3://minioadmin:minioadmin@us-east-1/tether-test?endpoint=http://127.0.0.1:9000&path_style=true
//
// The test makes its own bucket, named after the DSN's with a random suffix,
// and removes it afterwards.
const s3TestEnv = "TETHER_TEST_S3"

// The same round trip on S3: the binary creates the bucket at Start, the
// payload goes to it, and the object there is not the payload.
func TestBinaryClaimCheckS3(t *testing.T) {
	base := os.Getenv(s3TestEnv)
	if base == "" {
		t.Skip(s3TestEnv + " is not set")
	}

	parsed, err := driver.ParseDSN(base)
	require.NoError(t, err)

	suffix := make([]byte, 4)
	_, err = rand.Read(suffix)
	require.NoError(t, err)

	bucket := strings.TrimPrefix(parsed.Path, "/") + "-" + hex.EncodeToString(suffix)
	dsn := strings.Replace(base, parsed.Path, "/"+bucket, 1)

	cfg := claimConfig(t, dsn)

	// The binary's own store, opened the way newApp opens it, to look at
	// the bucket and clean it up.
	check, err := cfg.claimStore()
	require.NoError(t, err)

	tr, err := openClaimStore(t.Context(), dsn, check)
	require.NoError(t, err)

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), waitTimeout)
		defer cancel()

		emptyBucket(ctx, t, tr, bucket)
		_ = tr.DeleteBucket(ctx, bucket)
		_ = tr.Close(ctx)
	})

	s := start(t, cfg, testToken, false)
	payload := roundTrip(t, s)

	it, err := tr.List(t.Context(), bucket, driver.WithPrefix("log/"))
	require.NoError(t, err)

	var keys []string

	for {
		o, nerr := it.Next(t.Context())
		if errors.Is(nerr, io.EOF) {
			break
		}

		require.NoError(t, nerr)

		keys = append(keys, o.Key)
	}

	require.Len(t, keys, 1, "one log payload in the bucket")

	obj, err := tr.Get(t.Context(), bucket, keys[0])
	require.NoError(t, err)

	stored, err := io.ReadAll(obj)
	_ = obj.Close()

	require.NoError(t, err)
	assert.Less(t, len(stored), len(payload)/10, "compressed")
	assert.False(t, bytes.Contains(stored, []byte("frame-0042")), "encrypted")

	// The S3 driver is what the binary opened.
	assert.NotNil(t, s3driver.Unwrap(tr))
}

// emptyBucket deletes every object in bucket, best effort.
func emptyBucket(ctx context.Context, t *testing.T, tr *trove.Trove, bucket string) {
	t.Helper()

	for {
		it, err := tr.List(ctx, bucket)
		if err != nil {
			return
		}

		n := 0

		for {
			o, nerr := it.Next(ctx)
			if nerr != nil {
				break
			}

			_ = tr.Delete(ctx, bucket, o.Key)
			n++
		}

		if n == 0 {
			return
		}
	}
}
