package pki

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Defaults for Config.
const (
	// DefaultCAValidity is how long a tenant CA is valid: ten years.
	DefaultCAValidity = 10 * 365 * 24 * time.Hour

	// DefaultValidity is how long a device certificate is valid when the
	// request names no validity: 30 days.
	DefaultValidity = 720 * time.Hour

	// DefaultMaxValidity caps the validity a request may ask for: a year.
	DefaultMaxValidity = 365 * 24 * time.Hour

	// KeySize is the length of the encryption key in bytes (AES-256).
	KeySize = 32
)

// Config turns certificate issuance on and sets its limits. It is the
// "certs" block of the extension's config.
type Config struct {
	// Enabled turns the tenant CAs and device certificates on. Off, the
	// certificate routes answer 501 and a client certificate is never
	// looked at.
	Enabled bool `json:"enabled" yaml:"enabled"`

	// EncryptionKey seals every tenant CA's private key at rest, 32 random
	// bytes in standard base64 (openssl rand -base64 32). Every node of a
	// cell needs the same one, and losing it loses every CA. Required when
	// Enabled. The binary's TETHER_CA_KEY overrides it.
	EncryptionKey string `json:"encryption_key" yaml:"encryption_key"`

	// CAValidity is how long a new tenant CA is valid when the request
	// names no validity. Zero means DefaultCAValidity.
	CAValidity time.Duration `json:"ca_validity" yaml:"ca_validity"`

	// DefaultValidity is how long a device certificate is valid when the
	// request names no validity. Zero means DefaultValidity.
	DefaultValidity time.Duration `json:"default_validity" yaml:"default_validity"`

	// MaxValidity caps the validity a device certificate request may ask
	// for. Zero means DefaultMaxValidity.
	MaxValidity time.Duration `json:"max_validity" yaml:"max_validity"`
}

// DefaultConfig is off, with the default validities.
func DefaultConfig() Config {
	return Config{}.WithDefaults()
}

// WithDefaults returns c with zero durations set to their defaults.
func (c Config) WithDefaults() Config {
	if c.CAValidity == 0 {
		c.CAValidity = DefaultCAValidity
	}

	if c.DefaultValidity == 0 {
		c.DefaultValidity = DefaultValidity
	}

	if c.MaxValidity == 0 {
		c.MaxValidity = DefaultMaxValidity
	}

	return c
}

// Validate reports a config that cannot run: with Enabled, a missing or
// malformed key, a negative duration, or a default validity over the cap.
// Off, nothing is checked.
func (c Config) Validate() error {
	if !c.Enabled {
		return nil
	}

	if _, err := c.Key(); err != nil {
		return err
	}

	c = c.WithDefaults()

	switch {
	case c.CAValidity < 0 || c.DefaultValidity < 0 || c.MaxValidity < 0:
		return errors.New("certs: ca_validity, default_validity and max_validity must not be negative")
	case c.DefaultValidity > c.MaxValidity:
		return fmt.Errorf("certs: default_validity %s is over max_validity %s", c.DefaultValidity, c.MaxValidity)
	}

	return nil
}

// Key decodes EncryptionKey. Surrounding whitespace is ignored.
func (c Config) Key() ([]byte, error) {
	raw := strings.TrimSpace(c.EncryptionKey)
	if raw == "" {
		return nil, errors.New("certs.encryption_key is required (32 random bytes, base64)")
	}

	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(key) != KeySize {
		return nil, errors.New("certs.encryption_key must be 32 bytes in standard base64")
	}

	return key, nil
}
