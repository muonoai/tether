package main

import (
	"fmt"
	"strings"
)

// caKeyEnv names the environment variable that carries the key sealing every
// tenant CA's private key, overriding tether.certs.encryption_key, so it
// need not sit in the config file. When both are set the variable wins.
const caKeyEnv = "TETHER_CA_KEY"

// applyCerts lets TETHER_CA_KEY override the file, then checks the certs
// settings. Errors never quote the key.
func applyCerts(cfg *config, envKey string) error {
	if v := strings.TrimSpace(envKey); v != "" {
		cfg.Tether.Certs.EncryptionKey = v
	}

	if err := cfg.Tether.Certs.Validate(); err != nil {
		return fmt.Errorf("tether: %w (or set %s)", err, caKeyEnv)
	}

	return nil
}
