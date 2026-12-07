package pki

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/muonoai/tether/id"
)

// sealVersion is the first byte of every sealed key, so a later format or a
// rotated master key can tell its blobs apart.
const sealVersion byte = 1

// ErrUnseal means a sealed CA key did not open: the encryption key is not the
// one it was sealed with, the blob belongs to another tenant, or it was
// changed.
var ErrUnseal = errors.New("tether/pki: sealed key does not open")

// Sealer encrypts CA private keys at rest with AES-256-GCM. The tenant ID is
// the additional data, so a blob copied onto another tenant's row does not
// open there.
type Sealer struct {
	aead cipher.AEAD
}

// NewSealer returns a Sealer for a 32 byte key.
func NewSealer(key []byte) (*Sealer, error) {
	if len(key) != KeySize {
		return nil, fmt.Errorf("tether/pki: encryption key is %d bytes, want %d", len(key), KeySize)
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: %w", err)
	}

	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: %w", err)
	}

	return &Sealer{aead: aead}, nil
}

// Seal encrypts plain for the tenant: the version byte, a random nonce, then
// the ciphertext and tag.
func (s *Sealer) Seal(tenantID id.TenantID, plain []byte) ([]byte, error) {
	nonce := make([]byte, s.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("tether/pki: nonce: %w", err)
	}

	out := make([]byte, 0, 1+len(nonce)+len(plain)+s.aead.Overhead())
	out = append(out, sealVersion)
	out = append(out, nonce...)

	return s.aead.Seal(out, nonce, plain, additional(tenantID)), nil
}

// Open decrypts what Seal made for the tenant. Anything that does not open
// wraps ErrUnseal.
func (s *Sealer) Open(tenantID id.TenantID, sealed []byte) ([]byte, error) {
	n := s.aead.NonceSize()
	if len(sealed) < 1+n+s.aead.Overhead() || sealed[0] != sealVersion {
		return nil, fmt.Errorf("%w: malformed", ErrUnseal)
	}

	plain, err := s.aead.Open(nil, sealed[1:1+n], sealed[1+n:], additional(tenantID))
	if err != nil {
		return nil, ErrUnseal
	}

	return plain, nil
}

// additional binds a blob to its tenant.
func additional(tenantID id.TenantID) []byte {
	return []byte("tether/pki/ca/" + tenantID.String())
}
