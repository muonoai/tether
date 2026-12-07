package extension

import (
	"bytes"
	"context"
	"crypto/hkdf"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/xraph/trove"
	"github.com/xraph/trove/driver"
	"github.com/xraph/trove/middleware/compress"
	"github.com/xraph/trove/middleware/encrypt"
	"github.com/xraph/vessel"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/broker"
)

// DefaultClaimBucket is the trove bucket claim-checked payloads go to when
// the config names none.
const DefaultClaimBucket = "tether-claims"

// claimKeyLen is the size of the claim-check's master key: AES-256.
const claimKeyLen = 32

// ErrTroveRequired is returned by Start when the claim-check is enabled and
// there is no trove to keep the payloads in.
var ErrTroveRequired = errors.New("tether: the claim-check needs trove; " +
	"register trove's extension (github.com/xraph/trove/extension) or pass WithTrove, " +
	"or set claim_check.enabled to false")

// ClaimCheckConfig configures the claim-check: in a cell, a QoS 1 or 2
// payload or a retained message's payload over the tenant's threshold goes to
// trove (S3, local disk, anything trove drives), compressed and encrypted, and
// the cell's log and retained bucket carry a reference to it. The node that
// delivers the message fetches it, so subscribers get the original bytes.
type ClaimCheckConfig struct {
	// Enabled turns the claim-check on. It needs the cluster: a single node
	// has no log to keep payloads out of.
	Enabled bool `json:"enabled" yaml:"enabled"`

	// Threshold is the payload size in bytes above which a message is
	// claim-checked, for a tenant whose limits set no claim_threshold of
	// their own. Zero means 512 KiB (broker.DefaultClaimThreshold).
	Threshold int `json:"threshold" yaml:"threshold"`

	// Store names the trove in the DI container, for trove's multi-store
	// mode. Empty takes the default one. WithTrove overrides both.
	Store string `json:"store" yaml:"store"`

	// Bucket is the trove bucket the payloads go to, created at Start if
	// it does not exist. Empty means "tether-claims".
	Bucket string `json:"bucket" yaml:"bucket"`

	// EncryptionKey is the master key, 32 random bytes in standard base64
	// (openssl rand -base64 32). Each tenant's payloads are sealed with
	// AES-256-GCM under a key derived from it and the tenant ID, so one
	// tenant's object never opens under another's key. Every node of the
	// cell needs the same key. Required unless DisableEncryption.
	EncryptionKey string `json:"encryption_key" yaml:"encryption_key"`

	// DisableEncryption stores payloads unencrypted.
	DisableEncryption bool `json:"disable_encryption" yaml:"disable_encryption"`

	// DisableCompression stores payloads uncompressed. Otherwise they are
	// compressed with zstd when that makes them smaller.
	DisableCompression bool `json:"disable_compression" yaml:"disable_compression"`

	// FetchTimeout bounds one fetch. Zero means 5 s.
	FetchTimeout time.Duration `json:"fetch_timeout" yaml:"fetch_timeout"`

	// SweepInterval is how often the cell deletes the payloads nothing can
	// read any more: a log payload once the log has dropped its entry
	// (cluster.log_max_age plus two hours), a retained one once no retained
	// message names it. Zero means 10 minutes; negative never sweeps.
	SweepInterval time.Duration `json:"sweep_interval" yaml:"sweep_interval"`
}

// Validate reports a config Start cannot run: the claim-check on without the
// cluster, a negative threshold or fetch timeout, or a missing or malformed
// encryption key.
func (c ClaimCheckConfig) Validate(clusterOn bool) error {
	if !c.Enabled {
		return nil
	}

	if !clusterOn {
		return errors.New("claim_check needs cluster.enabled: without a cell there is no log to keep payloads out of")
	}

	if c.Threshold < 0 || c.FetchTimeout < 0 {
		return errors.New("claim_check threshold and fetch_timeout must not be negative")
	}

	if !c.DisableEncryption {
		if _, err := c.masterKey(); err != nil {
			return err
		}
	}

	return nil
}

// masterKey decodes EncryptionKey.
func (c ClaimCheckConfig) masterKey() ([]byte, error) {
	if c.EncryptionKey == "" {
		return nil, errors.New("claim_check.encryption_key is required (32 random bytes, base64), or set claim_check.disable_encryption")
	}

	key, err := base64.StdEncoding.DecodeString(c.EncryptionKey)
	if err != nil || len(key) != claimKeyLen {
		return nil, errors.New("claim_check.encryption_key must be 32 bytes in standard base64")
	}

	return key, nil
}

// WithClaimCheck turns the claim-check on, configured by cfg (Enabled false
// leaves it off). It needs WithCluster, and a trove: trove's extension in the
// app or WithTrove, or Start fails with ErrTroveRequired. The "claim_check"
// block of the config file sets the same thing.
func WithClaimCheck(cfg ClaimCheckConfig) Option {
	return func(e *Extension) { e.config.ClaimCheck = cfg }
}

// WithTrove keeps the claim-check's payloads in t instead of the trove in the
// DI container. The extension never closes it.
func WithTrove(t *trove.Trove) Option {
	return func(e *Extension) { e.trove = t }
}

// newClaims builds the broker's claim-check from the config and the trove,
// creating the bucket. nil when the claim-check is off.
func (e *Extension) newClaims(ctx context.Context) (*broker.Claims, error) {
	cfg := e.config.ClaimCheck
	if !cfg.Enabled {
		return nil, nil //nolint:nilnil // off: nothing to build
	}

	t := e.trove
	if t == nil {
		var err error

		if cfg.Store != "" {
			t, err = vessel.InjectNamed[*trove.Trove](e.App().Container(), cfg.Store)
		} else {
			t, err = vessel.Inject[*trove.Trove](e.App().Container())
		}

		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTroveRequired, err)
		}
	}

	store, err := newTroveClaims(t, cfg)
	if err != nil {
		return nil, err
	}

	if err := store.ensureBucket(ctx); err != nil {
		return nil, err
	}

	return &broker.Claims{
		Store:         store,
		Threshold:     cfg.Threshold,
		FetchTimeout:  cfg.FetchTimeout,
		SweepInterval: cfg.SweepInterval,
	}, nil
}

// troveClaims is the claim store on trove. A payload is compressed (zstd,
// when that makes it smaller), then sealed with AES-256-GCM under its
// tenant's key, by trove's own middleware, which it applies itself rather
// than registering on t: t may be the app's shared trove, and trove's
// facade unwraps a read in the order it wraps a write, which would try to
// decompress before decrypting.
type troveClaims struct {
	t        *trove.Trove
	bucket   string
	compress *compress.Compress // nil: off
	encrypt  *encrypt.Encrypt   // nil: off
}

var _ broker.ClaimStore = (*troveClaims)(nil)

func newTroveClaims(t *trove.Trove, cfg ClaimCheckConfig) (*troveClaims, error) {
	s := &troveClaims{t: t, bucket: cfg.Bucket}
	if s.bucket == "" {
		s.bucket = DefaultClaimBucket
	}

	if !cfg.DisableCompression {
		s.compress = compress.New()
	}

	if !cfg.DisableEncryption {
		master, err := cfg.masterKey()
		if err != nil {
			return nil, err
		}

		s.encrypt = encrypt.New(encrypt.WithKeyProvider(tenantKeys{master: master}))
	}

	return s, nil
}

// ensureBucket creates the bucket, or makes sure it is there and readable. An
// S3 role that may use a bucket but not create one gets access denied from
// CreateBucket even when the bucket exists, so a refused create falls back to
// listing one key, which is what the sweeper needs anyway.
func (s *troveClaims) ensureBucket(ctx context.Context) error {
	err := s.t.CreateBucket(ctx, s.bucket)
	if err == nil || errors.Is(err, trove.ErrBucketExists) {
		return nil
	}

	if _, lerr := s.t.List(ctx, s.bucket, driver.WithMaxKeys(1)); lerr != nil {
		return fmt.Errorf("tether: claim-check bucket %q: create: %w; list: %w", s.bucket, err, lerr)
	}

	return nil
}

// claimTenantKey carries the tenant ID to tenantKeys through the context
// trove's middleware hands it.
type claimTenantKey struct{}

// tenantKeys gives each tenant its own AES-256 key: HKDF-SHA256 of the master
// key, with the tenant ID as the info.
type tenantKeys struct {
	master []byte
}

// Key derives the key of the tenant in ctx.
func (k tenantKeys) Key(ctx context.Context) ([]byte, error) {
	tenantID, ok := ctx.Value(claimTenantKey{}).(string)
	if !ok || tenantID == "" {
		return nil, errors.New("tether: claim-check: no tenant to derive the key for")
	}

	return hkdf.Key(sha256.New, k.master, nil, "tether claim-check "+tenantID, claimKeyLen)
}

// nopCloser is a buffer the write middleware can close.
type nopCloser struct{ *bytes.Buffer }

func (nopCloser) Close() error { return nil }

// Put compresses, encrypts and stores payload under key.
func (s *troveClaims) Put(ctx context.Context, tenantID, key string, payload []byte) error {
	ctx = context.WithValue(ctx, claimTenantKey{}, tenantID)

	var (
		buf bytes.Buffer
		w   io.WriteCloser = nopCloser{&buf}
		err error
	)

	// Outermost first in the data's path: compress, then encrypt.
	if s.encrypt != nil {
		if w, err = s.encrypt.WrapWriter(ctx, w, key); err != nil {
			return err
		}
	}

	if s.compress != nil {
		if w, err = s.compress.WrapWriter(ctx, w, key); err != nil {
			return err
		}
	}

	_, werr := w.Write(payload)
	if cerr := w.Close(); werr == nil {
		werr = cerr
	}

	if werr != nil {
		return werr
	}

	_, err = s.t.Put(ctx, s.bucket, key, bytes.NewReader(buf.Bytes()),
		driver.WithContentType("application/octet-stream"),
		driver.WithMetadata(map[string]string{"tether-tenant": tenantID}))

	return err
}

// Get fetches, decrypts and decompresses the payload under key. A missing
// object wraps tether.ErrNotFound.
func (s *troveClaims) Get(ctx context.Context, tenantID, key string) ([]byte, error) {
	ctx = context.WithValue(ctx, claimTenantKey{}, tenantID)

	obj, err := s.t.Get(ctx, s.bucket, key)
	if err != nil {
		if errors.Is(err, trove.ErrObjectNotFound) || errors.Is(err, trove.ErrNotFound) {
			return nil, fmt.Errorf("%w: %w", tether.ErrNotFound, err)
		}

		return nil, err
	}

	defer func() { _ = obj.Close() }()

	r := obj.ReadCloser

	// The reverse of Put: decrypt, then decompress.
	if s.encrypt != nil {
		if r, err = s.encrypt.WrapReader(ctx, r, obj.Info); err != nil {
			return nil, err
		}
	}

	if s.compress != nil {
		if r, err = s.compress.WrapReader(ctx, r, obj.Info); err != nil {
			return nil, err
		}
	}

	return io.ReadAll(r)
}

// Delete removes key; a missing one is not an error.
func (s *troveClaims) Delete(ctx context.Context, key string) error {
	err := s.t.Delete(ctx, s.bucket, key)
	if errors.Is(err, trove.ErrObjectNotFound) || errors.Is(err, trove.ErrNotFound) {
		return nil
	}

	return err
}

// claimListPage is how many keys one trove List call asks for.
const claimListPage = 1000

// List calls fn for every object under prefix, page by page.
func (s *troveClaims) List(ctx context.Context, prefix string, fn func(broker.ClaimObject) error) error {
	return s.pages(ctx, prefix, false, func(it *driver.ObjectIterator) error {
		for {
			o, err := it.Next(ctx)
			if errors.Is(err, io.EOF) {
				return nil
			}

			if err != nil {
				return err
			}

			if err := fn(broker.ClaimObject{Key: o.Key, Modified: o.LastModified}); err != nil {
				return err
			}
		}
	})
}

// Dirs returns the prefixes one "/" deeper than prefix.
func (s *troveClaims) Dirs(ctx context.Context, prefix string) ([]string, error) {
	var out []string

	err := s.pages(ctx, prefix, true, func(it *driver.ObjectIterator) error {
		out = append(out, it.CommonPrefixes()...)

		return nil
	})

	return out, err
}

// pages runs fn on every page of a listing of prefix, folded at "/" when
// dirs is set.
func (s *troveClaims) pages(ctx context.Context, prefix string, dirs bool, fn func(*driver.ObjectIterator) error) error {
	cursor := ""

	for {
		opts := []driver.ListOption{driver.WithPrefix(prefix), driver.WithMaxKeys(claimListPage)}
		if dirs {
			opts = append(opts, driver.WithDelimiter("/"))
		}

		if cursor != "" {
			opts = append(opts, driver.WithCursor(cursor))
		}

		it, err := s.t.List(ctx, s.bucket, opts...)
		if err != nil {
			return err
		}

		err = fn(it)
		cursor = it.NextToken()

		_ = it.Close()

		if err != nil {
			return err
		}

		if cursor == "" {
			return nil
		}
	}
}
