package pki

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net/url"
	"strings"
	"time"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/id"
)

const (
	// Backdate is how far before the issuing moment a certificate's
	// NotBefore lies, so a device whose clock runs a little behind accepts
	// it at once.
	Backdate = 5 * time.Minute

	// CRLValidity is how long a CRL says it is current (its NextUpdate).
	CRLValidity = 24 * time.Hour

	// MinRSABits is the smallest RSA key a CSR may carry.
	MinRSABits = 2048

	// serialBytes is the size of a serial number: 128 bits.
	serialBytes = 16

	// maxSerialHex is the longest serial RFC 5280 allows, 20 octets.
	maxSerialHex = 40

	// uriScheme and uriPrefix spell the device URI SAN,
	// urn:tether:tenant:<tenant ID>:device:<device ID>.
	uriScheme  = "urn"
	uriPrefix  = "tether:tenant:"
	uriDevice  = ":device:"
	pemCert    = "CERTIFICATE"
	pemCSR     = "CERTIFICATE REQUEST"
	pemOldCSR  = "NEW CERTIFICATE REQUEST"
	pemCRL     = "X509 CRL"
	caNameBase = "Tether device CA "
)

// ErrNoDevice means a certificate carries no device URI SAN, or more than
// one, or one that does not parse.
var ErrNoDevice = errors.New("tether/pki: certificate names no device")

// Authority is a tenant CA ready to sign: its certificate and private key.
type Authority struct {
	// Cert is the CA certificate.
	Cert *x509.Certificate

	key crypto.Signer
}

// GenerateCA makes a new ECDSA P-256 self-signed CA certificate valid from
// now (less Backdate) for validity. An empty commonName becomes
// "Tether device CA <tenant ID>". It returns the authority, the certificate
// as PEM and the private key as PKCS #8 DER, which the caller seals.
func GenerateCA(tenantID id.TenantID, commonName string, validity time.Duration, now time.Time) (a *Authority, certPEM string, keyDER []byte, err error) {
	if validity <= 0 {
		return nil, "", nil, fmt.Errorf("%w: CA validity must be positive", tether.ErrInvalidInput)
	}

	if commonName == "" {
		commonName = caNameBase + tenantID.String()
	}

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, "", nil, fmt.Errorf("tether/pki: generate CA key: %w", err)
	}

	serial, _, err := NewSerial()
	if err != nil {
		return nil, "", nil, err
	}

	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: commonName, Organization: []string{"Tether"}},
		NotBefore:             now.Add(-Backdate).UTC(),
		NotAfter:              now.Add(validity).UTC(),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, "", nil, fmt.Errorf("tether/pki: create CA certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, "", nil, fmt.Errorf("tether/pki: parse CA certificate: %w", err)
	}

	keyDER, err = x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, "", nil, fmt.Errorf("tether/pki: encode CA key: %w", err)
	}

	return &Authority{Cert: cert, key: key}, EncodeCertificate(der), keyDER, nil
}

// LoadAuthority builds an authority from a stored CA certificate and its
// PKCS #8 key, and checks that they belong together.
func LoadAuthority(certPEM string, keyDER []byte) (*Authority, error) {
	cert, err := ParseCertificatePEM(certPEM)
	if err != nil {
		return nil, err
	}

	parsed, err := x509.ParsePKCS8PrivateKey(keyDER)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: parse CA key: %w", err)
	}

	key, ok := parsed.(crypto.Signer)
	if !ok {
		return nil, errors.New("tether/pki: CA key cannot sign")
	}

	pub, ok := key.Public().(interface{ Equal(crypto.PublicKey) bool })
	if !ok || !pub.Equal(cert.PublicKey) {
		return nil, errors.New("tether/pki: CA key does not match its certificate")
	}

	return &Authority{Cert: cert, key: key}, nil
}

// Leaf describes a device certificate to issue.
type Leaf struct {
	TenantID id.TenantID
	DeviceID id.DeviceID

	// CommonName is the subject CN: the device's pinned client ID, or its
	// device ID when it is not pinned.
	CommonName string

	// PublicKey is the device's key, from its CSR.
	PublicKey crypto.PublicKey

	// NotBefore and NotAfter bound the certificate. NotAfter is cut to the
	// CA's own NotAfter.
	NotBefore time.Time
	NotAfter  time.Time
}

// Issued is a certificate an authority signed.
type Issued struct {
	Cert   *x509.Certificate
	DER    []byte
	Serial string
}

// Issue signs a client certificate for the leaf: a fresh 128 bit serial,
// subject CN only, the device URI SAN, key usage digital signature,
// extended key usage client auth, and no CA rights.
func (a *Authority) Issue(l Leaf) (*Issued, error) {
	if err := checkPublicKey(l.PublicKey); err != nil {
		return nil, err
	}

	if l.CommonName == "" || l.TenantID.IsNil() || l.DeviceID.IsNil() {
		return nil, fmt.Errorf("%w: a certificate needs a common name, a tenant and a device", tether.ErrInvalidInput)
	}

	notAfter := l.NotAfter
	if notAfter.After(a.Cert.NotAfter) {
		notAfter = a.Cert.NotAfter
	}

	if !notAfter.After(l.NotBefore) {
		return nil, fmt.Errorf("%w: the certificate would expire before it starts (is the CA expired?)", tether.ErrInvalidInput)
	}

	serial, hexSerial, err := NewSerial()
	if err != nil {
		return nil, err
	}

	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: l.CommonName},
		URIs:                  []*url.URL{DeviceURI(l.TenantID, l.DeviceID)},
		NotBefore:             l.NotBefore.UTC(),
		NotAfter:              notAfter.UTC(),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, a.Cert, l.PublicKey, a.key)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: sign certificate: %w", err)
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: parse certificate: %w", err)
	}

	return &Issued{Cert: cert, DER: der, Serial: hexSerial}, nil
}

// CRL returns a PEM X.509 CRL signed by the authority that lists every
// revoked record, current from now for CRLValidity. Its number is now in
// nanoseconds, so a later CRL always has a larger one.
func (a *Authority) CRL(revoked []*Certificate, now time.Time) ([]byte, error) {
	entries := make([]x509.RevocationListEntry, 0, len(revoked))

	for _, c := range revoked {
		if c.RevokedAt == nil {
			continue
		}

		n, ok := new(big.Int).SetString(c.Serial, 16)
		if !ok {
			return nil, fmt.Errorf("tether/pki: stored serial %q is not hex", c.Serial)
		}

		entries = append(entries, x509.RevocationListEntry{SerialNumber: n, RevocationTime: c.RevokedAt.UTC()})
	}

	der, err := x509.CreateRevocationList(rand.Reader, &x509.RevocationList{
		RevokedCertificateEntries: entries,
		Number:                    big.NewInt(now.UnixNano()),
		ThisUpdate:                now.UTC(),
		NextUpdate:                now.Add(CRLValidity).UTC(),
	}, a.Cert, a.key)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: sign CRL: %w", err)
	}

	return pem.EncodeToMemory(&pem.Block{Type: pemCRL, Bytes: der}), nil
}

// ParseCSR decodes a PEM certificate request and checks its signature and
// its key: ECDSA P-256 or P-384, Ed25519, or RSA of at least 2048 bits. Its
// subject and SANs are not looked at; the issued certificate never carries
// them. A failure wraps tether.ErrInvalidInput.
func ParseCSR(pemText string) (*x509.CertificateRequest, error) {
	block, _ := pem.Decode([]byte(strings.TrimSpace(pemText)))
	if block == nil || (block.Type != pemCSR && block.Type != pemOldCSR) {
		return nil, fmt.Errorf("%w: csr_pem must hold one PEM CERTIFICATE REQUEST block", tether.ErrInvalidInput)
	}

	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: csr_pem does not parse", tether.ErrInvalidInput)
	}

	if err := csr.CheckSignature(); err != nil {
		return nil, fmt.Errorf("%w: the CSR's signature does not verify", tether.ErrInvalidInput)
	}

	if err := checkPublicKey(csr.PublicKey); err != nil {
		return nil, err
	}

	return csr, nil
}

// checkPublicKey accepts the key types a device certificate may carry.
func checkPublicKey(pub crypto.PublicKey) error {
	switch k := pub.(type) {
	case *ecdsa.PublicKey:
		if k.Curve == elliptic.P256() || k.Curve == elliptic.P384() {
			return nil
		}

		return fmt.Errorf("%w: an ECDSA key must be on P-256 or P-384", tether.ErrInvalidInput)
	case ed25519.PublicKey:
		return nil
	case *rsa.PublicKey:
		if k.N.BitLen() >= MinRSABits {
			return nil
		}

		return fmt.Errorf("%w: an RSA key must have at least %d bits", tether.ErrInvalidInput, MinRSABits)
	default:
		return fmt.Errorf("%w: the key must be ECDSA P-256 or P-384, Ed25519 or RSA", tether.ErrInvalidInput)
	}
}

// ParseCertificatePEM decodes the first PEM CERTIFICATE block of s.
func ParseCertificatePEM(s string) (*x509.Certificate, error) {
	block, _ := pem.Decode([]byte(s))
	if block == nil || block.Type != pemCert {
		return nil, errors.New("tether/pki: no PEM certificate")
	}

	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("tether/pki: parse certificate: %w", err)
	}

	return cert, nil
}

// EncodeCertificate returns der as one PEM CERTIFICATE block.
func EncodeCertificate(der []byte) string {
	return string(pem.EncodeToMemory(&pem.Block{Type: pemCert, Bytes: der}))
}

// Fingerprint is the lowercase hex SHA-256 of a certificate's DER.
func Fingerprint(der []byte) string {
	sum := sha256.Sum256(der)

	return hex.EncodeToString(sum[:])
}

// NewSerial returns a random 128 bit serial number with its top bit set, so
// its hex form is always 32 characters, and that hex form.
func NewSerial() (*big.Int, string, error) {
	b := make([]byte, serialBytes)
	if _, err := rand.Read(b); err != nil {
		return nil, "", fmt.Errorf("tether/pki: serial: %w", err)
	}

	b[0] |= 0x80

	return new(big.Int).SetBytes(b), hex.EncodeToString(b), nil
}

// SerialHex is the stored form of a serial number: lowercase hex, at least
// 32 characters.
func SerialHex(n *big.Int) string {
	return fmt.Sprintf("%032x", n)
}

// NormalizeSerial lowercases s and strips surrounding whitespace, so a
// serial a caller copied in upper case finds its record.
func NormalizeSerial(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// CheckSerial reports whether s is a stored serial: 1 to 40 lowercase hex
// characters. The error is not a tether sentinel.
func CheckSerial(s string) error {
	if s == "" || len(s) > maxSerialHex {
		return errors.New("serial must be 1 to 40 hex characters")
	}

	for i := range len(s) {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return errors.New("serial must be lowercase hex")
		}
	}

	return nil
}

// DeviceURI is the URI SAN that names a device:
// urn:tether:tenant:<tenant ID>:device:<device ID>.
func DeviceURI(tenantID id.TenantID, deviceID id.DeviceID) *url.URL {
	return &url.URL{Scheme: uriScheme, Opaque: uriPrefix + tenantID.String() + uriDevice + deviceID.String()}
}

// ParseDeviceURI reads the tenant and device out of a device URI SAN.
func ParseDeviceURI(u *url.URL) (tenantID id.TenantID, deviceID id.DeviceID, err error) {
	if u == nil || u.Scheme != uriScheme || !strings.HasPrefix(u.Opaque, uriPrefix) {
		return id.Nil, id.Nil, ErrNoDevice
	}

	tenantPart, devicePart, ok := strings.Cut(strings.TrimPrefix(u.Opaque, uriPrefix), uriDevice)
	if !ok {
		return id.Nil, id.Nil, ErrNoDevice
	}

	tenantID, err = id.ParseTenantID(tenantPart)
	if err != nil {
		return id.Nil, id.Nil, fmt.Errorf("%w: tenant: %w", ErrNoDevice, err)
	}

	deviceID, err = id.ParseDeviceID(devicePart)
	if err != nil {
		return id.Nil, id.Nil, fmt.Errorf("%w: device: %w", ErrNoDevice, err)
	}

	return tenantID, deviceID, nil
}

// DeviceOf returns the tenant and device a certificate names. It needs
// exactly one URI SAN in the tether URN form; anything else wraps
// ErrNoDevice.
func DeviceOf(cert *x509.Certificate) (tenantID id.TenantID, deviceID id.DeviceID, err error) {
	found := false

	for _, u := range cert.URIs {
		if u.Scheme != uriScheme || !strings.HasPrefix(u.Opaque, uriPrefix) {
			continue
		}

		if found {
			return id.Nil, id.Nil, fmt.Errorf("%w: more than one device URI", ErrNoDevice)
		}

		tenantID, deviceID, err = ParseDeviceURI(u)
		if err != nil {
			return id.Nil, id.Nil, err
		}

		found = true
	}

	if !found {
		return id.Nil, id.Nil, ErrNoDevice
	}

	return tenantID, deviceID, nil
}
