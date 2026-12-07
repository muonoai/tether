package cluster

import (
	"fmt"
	"strconv"

	"github.com/nats-io/nats.go"

	"github.com/muonoai/tether"
)

// The headers of a claim-checked log entry (Claim).
const (
	hdrClaimKey  = "Tether-Claim"
	hdrClaimSize = "Tether-Claim-Size"
	hdrClaimSum  = "Tether-Claim-Sum"
)

// claimSumLen is the length of Claim.Sum: a SHA-256 in lowercase hex.
const claimSumLen = 64

// Claim stands in for a payload the broker's claim-check moved out of the
// cell into object storage. A log entry or retained value that carries one
// has no payload of its own: Key names the object that holds it, Size is its
// length and Sum its SHA-256 in lowercase hex, so a reader can tell the bytes
// it fetched are the ones that were published. The cluster package only
// carries a claim; the broker stores and fetches the payload.
type Claim struct {
	Key  string `json:"key"`
	Size int64  `json:"size"`
	Sum  string `json:"sum"`
}

// IsZero reports whether c names no object, which is the case for every
// message that carries its payload itself.
func (c Claim) IsZero() bool { return c.Key == "" }

// check says why c cannot travel in a header or a value: an object key that
// is not a header value, a negative size or a sum that is not a SHA-256 in
// lowercase hex. The error wraps tether.ErrInvalidInput.
func (c Claim) check() error {
	if !headerSafe(c.Key) || c.Size < 0 || !validSum(c.Sum) {
		return fmt.Errorf("cluster: claim %q: bad key, size or sum: %w", c.Key, tether.ErrInvalidInput)
	}

	return nil
}

func validSum(s string) bool {
	if len(s) != claimSumLen {
		return false
	}

	for i := range len(s) {
		if c := s[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}

	return true
}

// encode sets c's headers on h.
func (c Claim) encode(h nats.Header) {
	h.Set(hdrClaimKey, c.Key)
	h.Set(hdrClaimSize, strconv.FormatInt(c.Size, 10))
	h.Set(hdrClaimSum, c.Sum)
}

// decodeClaim reads the claim of a log entry's headers, the zero Claim when
// the entry has none.
func decodeClaim(h nats.Header) (Claim, error) {
	key := h.Get(hdrClaimKey)
	if key == "" {
		return Claim{}, nil
	}

	size, err := strconv.ParseInt(h.Get(hdrClaimSize), 10, 64)
	if err != nil {
		return Claim{}, fmt.Errorf("bad %s header: %w", hdrClaimSize, err)
	}

	c := Claim{Key: key, Size: size, Sum: h.Get(hdrClaimSum)}
	if err := c.check(); err != nil {
		return Claim{}, err
	}

	return c, nil
}
