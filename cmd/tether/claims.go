package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xraph/trove"
	"github.com/xraph/trove/driver"
	"github.com/xraph/trove/drivers/localdriver"
	"github.com/xraph/trove/drivers/s3driver"
)

const (
	// claimStoreDSNEnv names the environment variable that carries the
	// claim store's DSN, so S3 credentials need not sit in the config file.
	// When both are set the variable wins.
	claimStoreDSNEnv = "TETHER_CLAIM_STORE_DSN"

	// claimKeyEnv names the environment variable that carries the
	// claim-check's master key, overriding tether.claim_check.encryption_key.
	claimKeyEnv = "TETHER_CLAIM_KEY"

	// The schemes server.claim_store.dsn takes.
	schemeS3    = "s3"
	schemeFile  = "file"
	schemeLocal = "local"

	// claimOpenTimeout bounds opening the claim store's driver.
	claimOpenTimeout = 30 * time.Second
)

// claimStoreConfig is where the claim-check keeps the payloads it takes out
// of the cell's log.
type claimStoreConfig struct {
	// DSN picks the store and where it is:
	//
	//	s3://REGION/BUCKET
	//	s3://ACCESS_KEY:SECRET@REGION/BUCKET?endpoint=http://minio:9000&path_style=true
	//	file:///var/lib/tether/claims
	//	local://./data/claims
	//
	// An s3 DSN without a key and secret takes the AWS SDK's default chain
	// (the AWS_* variables, the shared config files, an instance or pod
	// role). TETHER_CLAIM_STORE_DSN overrides it. It may hold the secret,
	// so nothing logs it.
	DSN string `yaml:"dsn"`
}

// dsn is the DSN without the whitespace a secret file or an environment
// variable tends to carry at its end.
func (c claimStoreConfig) dsn() string { return strings.TrimSpace(c.DSN) }

// applyClaims lets TETHER_CLAIM_STORE_DSN and TETHER_CLAIM_KEY override the
// file, then checks the claim-check settings. Nothing here opens the store.
func applyClaims(cfg *config, envDSN, envKey string) error {
	if v := strings.TrimSpace(envDSN); v != "" {
		cfg.Server.ClaimStore.DSN = v
	}

	if v := strings.TrimSpace(envKey); v != "" {
		cfg.Tether.ClaimCheck.EncryptionKey = v
	}

	_, err := cfg.claimStore()

	return err
}

// claimStore checks the claim-check settings and returns the parsed DSN, nil
// when the claim-check is off. A DSN with the claim-check off is left alone,
// so turning it off is one key. An s3 DSN names the bucket, and
// tether.claim_check.bucket must be empty or the same bucket. Errors never
// quote the DSN.
func (c config) claimStore() (*driver.DSNConfig, error) {
	cc := c.Tether.ClaimCheck
	if !cc.Enabled {
		return nil, nil //nolint:nilnil // off: no store
	}

	if err := cc.Validate(c.Tether.Cluster.Enabled); err != nil {
		return nil, fmt.Errorf("tether: %w", err)
	}

	dsn := c.Server.ClaimStore.dsn()
	if dsn == "" {
		return nil, fmt.Errorf("tether: tether.claim_check.enabled needs server.claim_store.dsn (or %s): "+
			"s3://REGION/BUCKET, or file:///path for one host", claimStoreDSNEnv)
	}

	parsed, err := driver.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("tether: server.claim_store.dsn: %w", err)
	}

	switch parsed.Scheme {
	case schemeS3:
		bucket := strings.TrimPrefix(parsed.Path, "/")
		if bucket == "" || strings.Contains(bucket, "/") {
			return nil, errors.New("tether: server.claim_store.dsn: an s3 DSN names one bucket and no more: s3://REGION/BUCKET")
		}

		if cc.Bucket != "" && cc.Bucket != bucket {
			return nil, fmt.Errorf("tether: tether.claim_check.bucket %q is not the bucket server.claim_store.dsn names; "+
				"leave it empty to use the DSN's", cc.Bucket)
		}

	case schemeFile:
		// url.Parse reads file://./claims as host "." and path "/claims",
		// which would put the payloads under /claims.
		if parsed.Host != "" {
			return nil, errors.New("tether: server.claim_store.dsn: file:// takes an absolute path (file:///var/lib/tether/claims); " +
				"use local://./path for one relative to the working directory")
		}

		if parsed.Path == "" {
			return nil, errors.New("tether: server.claim_store.dsn: file:// needs a path")
		}

	case schemeLocal:
		if parsed.Host+parsed.Path == "" {
			return nil, errors.New("tether: server.claim_store.dsn: local:// needs a path")
		}

	default:
		return nil, fmt.Errorf("tether: server.claim_store.dsn: scheme %q is not supported (want %s, %s or %s)",
			parsed.Scheme, schemeS3, schemeFile, schemeLocal)
	}

	return parsed, nil
}

// claimBucket is the bucket the claim-check uses: an s3 DSN's own bucket, or
// what tether.claim_check.bucket says (empty is the extension's default).
func claimBucket(parsed *driver.DSNConfig, configured string) string {
	if parsed.Scheme == schemeS3 {
		return strings.TrimPrefix(parsed.Path, "/")
	}

	return configured
}

// openClaimStore opens the trove the claim-check keeps its payloads in. The
// S3 driver connects lazily, so a wrong key or an unreachable endpoint shows
// up at Start, when the extension makes sure the bucket is there.
func openClaimStore(ctx context.Context, dsn string, parsed *driver.DSNConfig) (*trove.Trove, error) {
	var drv driver.Driver

	switch parsed.Scheme {
	case schemeS3:
		drv = s3driver.New()
	default:
		drv = localdriver.New()
	}

	ctx, cancel := context.WithTimeout(ctx, claimOpenTimeout)
	defer cancel()

	if err := drv.Open(ctx, dsn); err != nil {
		return nil, fmt.Errorf("tether: open claim store (%s): %w", parsed.Scheme, err)
	}

	t, err := trove.Open(drv)
	if err != nil {
		_ = drv.Close(context.Background())

		return nil, fmt.Errorf("tether: open claim store (%s): %w", parsed.Scheme, err)
	}

	return t, nil
}
