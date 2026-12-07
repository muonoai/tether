package storetest

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/device"
	"github.com/muonoai/tether/id"
	"github.com/muonoai/tether/pki"
	"github.com/muonoai/tether/store"
)

// newSerial returns a fresh 32 character serial.
func newSerial(t *testing.T) string {
	t.Helper()

	_, s, err := pki.NewSerial()
	require.NoError(t, err)

	return s
}

func newCertificate(t *testing.T, tenantID id.TenantID, deviceID id.DeviceID, created time.Time) *pki.Certificate {
	t.Helper()

	return &pki.Certificate{
		Serial:            newSerial(t),
		TenantID:          tenantID,
		DeviceID:          deviceID,
		FingerprintSHA256: "ab01",
		NotBefore:         stamp(-time.Minute),
		NotAfter:          stamp(720 * time.Hour),
		CreatedAt:         created,
	}
}

func assertCertificateEqual(t *testing.T, want, got *pki.Certificate) {
	t.Helper()
	require.NotNil(t, got)
	assert.Equal(t, want.Serial, got.Serial)
	assert.Equal(t, want.TenantID, got.TenantID)
	assert.Equal(t, want.DeviceID, got.DeviceID)
	assert.Equal(t, want.FingerprintSHA256, got.FingerprintSHA256)
	assert.True(t, want.NotBefore.Equal(got.NotBefore), "NotBefore: want %v got %v", want.NotBefore, got.NotBefore)
	assert.True(t, want.NotAfter.Equal(got.NotAfter), "NotAfter: want %v got %v", want.NotAfter, got.NotAfter)
	assert.True(t, want.CreatedAt.Equal(got.CreatedAt), "CreatedAt: want %v got %v", want.CreatedAt, got.CreatedAt)
	assert.Equal(t, want.RevokedReason, got.RevokedReason)

	if want.RevokedAt == nil {
		assert.Nil(t, got.RevokedAt)
	} else {
		require.NotNil(t, got.RevokedAt)
		assert.True(t, want.RevokedAt.Equal(*got.RevokedAt), "RevokedAt: want %v got %v", *want.RevokedAt, *got.RevokedAt)
	}
}

func deviceFilter(tenantID id.TenantID, clientID string) device.ListFilter {
	return device.ListFilter{TenantID: tenantID, ClientID: clientID}
}

// ListDevices with a client ID returns only the tenant's devices pinned to
// it.
func testDeviceListByClientID(t *testing.T, s store.Store) {
	ctx := context.Background()

	tn := mustCreateTenant(t, s, newTenant())
	other := mustCreateTenant(t, s, newTenant())

	pinned := newDevice(tn.ID)
	pinned.ClientID = "hub-7"
	mustCreateDevice(t, s, pinned)

	unpinned := newDevice(tn.ID)
	unpinned.ClientID = ""
	mustCreateDevice(t, s, unpinned)

	elsewhere := newDevice(other.ID)
	elsewhere.ClientID = "hub-7"
	mustCreateDevice(t, s, elsewhere)

	got, err := s.ListDevices(ctx, deviceFilter(tn.ID, "hub-7"))
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, pinned.ID, got[0].ID)

	got, err = s.ListDevices(ctx, deviceFilter(tn.ID, "hub-8"))
	require.NoError(t, err)
	assert.Empty(t, got)

	got, err = s.ListDevices(ctx, deviceFilter(tn.ID, ""))
	require.NoError(t, err)
	assert.Len(t, got, 2, "no client ID lists them all")
}

// CertRequired starts false, changes only through SetCertRequired, and an
// UpdateDevice neither loses nor overwrites it.
func testDeviceCertRequired(t *testing.T, s store.Store) {
	ctx := context.Background()

	tn := mustCreateTenant(t, s, newTenant())
	d := mustCreateDevice(t, s, newDevice(tn.ID))

	got, err := s.GetDevice(ctx, tn.ID, d.ID)
	require.NoError(t, err)
	assert.False(t, got.CertRequired)

	set, err := s.SetCertRequired(ctx, tn.ID, d.ID, true)
	require.NoError(t, err)
	assert.True(t, set.CertRequired)
	assert.Equal(t, d.Name, set.Name)
	assert.False(t, set.UpdatedAt.Before(d.UpdatedAt))

	got, err = s.GetDevice(ctx, tn.ID, d.ID)
	require.NoError(t, err)
	assert.True(t, got.CertRequired)

	// A stale copy written back keeps the stored flag, and says so.
	stale := *d
	stale.CertRequired = false
	stale.Name = "renamed"
	require.NoError(t, s.UpdateDevice(ctx, &stale))
	assert.True(t, stale.CertRequired, "UpdateDevice writes the stored flag back")

	got, err = s.GetDevice(ctx, tn.ID, d.ID)
	require.NoError(t, err)
	assert.True(t, got.CertRequired)
	assert.Equal(t, "renamed", got.Name)

	byKey, err := s.GetDeviceByKey(ctx, d.KeyID)
	require.NoError(t, err)
	assert.True(t, byKey.CertRequired)

	set, err = s.SetCertRequired(ctx, tn.ID, d.ID, false)
	require.NoError(t, err)
	assert.False(t, set.CertRequired)

	_, err = s.SetCertRequired(ctx, id.NewTenantID(), d.ID, true)
	require.ErrorIs(t, err, tether.ErrNotFound, "another tenant's device")

	_, err = s.SetCertRequired(ctx, tn.ID, id.NewDeviceID(), true)
	require.ErrorIs(t, err, tether.ErrNotFound)
}

// A tenant has one CA; its key comes back byte for byte.
func testCACRUD(t *testing.T, s store.Store) {
	ctx := context.Background()

	tid := id.NewTenantID()
	ca := &pki.CA{TenantID: tid, CertificatePEM: "-----BEGIN CERTIFICATE-----\nx\n-----END CERTIFICATE-----\n", EncryptedKey: []byte{1, 0, 255, 7}}
	require.NoError(t, s.CreateCA(ctx, ca))
	assert.False(t, ca.CreatedAt.IsZero())

	got, err := s.GetCA(ctx, tid)
	require.NoError(t, err)
	assert.Equal(t, tid, got.TenantID)
	assert.Equal(t, ca.CertificatePEM, got.CertificatePEM)
	assert.Equal(t, ca.EncryptedKey, got.EncryptedKey)
	assert.True(t, ca.CreatedAt.Equal(got.CreatedAt))

	again := &pki.CA{TenantID: tid, CertificatePEM: "y", EncryptedKey: []byte{2}}
	require.ErrorIs(t, s.CreateCA(ctx, again), tether.ErrConflict)

	_, err = s.GetCA(ctx, id.NewTenantID())
	require.ErrorIs(t, err, tether.ErrNotFound)

	at := stamp(time.Hour)
	set := &pki.CA{TenantID: id.NewTenantID(), CertificatePEM: "z", EncryptedKey: []byte{3}, CreatedAt: at}
	require.NoError(t, s.CreateCA(ctx, set))

	got, err = s.GetCA(ctx, set.TenantID)
	require.NoError(t, err)
	assert.True(t, at.Equal(got.CreatedAt), "a set CreatedAt is kept")
}

func testCAInvalidInput(t *testing.T, s store.Store) {
	ctx := context.Background()

	for name, ca := range map[string]*pki.CA{
		"nil":       nil,
		"no tenant": {CertificatePEM: "x", EncryptedKey: []byte{1}},
		"no cert":   {TenantID: id.NewTenantID(), EncryptedKey: []byte{1}},
		"no key":    {TenantID: id.NewTenantID(), CertificatePEM: "x"},
	} {
		require.ErrorIs(t, s.CreateCA(ctx, ca), tether.ErrInvalidInput, name)
	}
}

// Certificates round-trip, are scoped to their tenant, keep their serial
// unique within it, and list by device in CreatedAt order.
func testCertificateCRUD(t *testing.T, s store.Store) {
	ctx := context.Background()

	tid, did := id.NewTenantID(), id.NewDeviceID()

	second := newCertificate(t, tid, did, stamp(2*time.Second))
	first := newCertificate(t, tid, did, stamp(time.Second))
	otherDevice := newCertificate(t, tid, id.NewDeviceID(), stamp(0))

	for _, c := range []*pki.Certificate{second, first, otherDevice} {
		require.NoError(t, s.CreateCertificate(ctx, c))
	}

	got, err := s.GetCertificate(ctx, tid, first.Serial)
	require.NoError(t, err)
	assertCertificateEqual(t, first, got)

	_, err = s.GetCertificate(ctx, id.NewTenantID(), first.Serial)
	require.ErrorIs(t, err, tether.ErrNotFound, "another tenant's serial")

	_, err = s.GetCertificate(ctx, tid, newSerial(t))
	require.ErrorIs(t, err, tether.ErrNotFound)

	dup := newCertificate(t, tid, did, time.Time{})
	dup.Serial = first.Serial
	require.ErrorIs(t, s.CreateCertificate(ctx, dup), tether.ErrConflict)

	// The same serial under another tenant is a different certificate.
	elsewhere := newCertificate(t, id.NewTenantID(), did, time.Time{})
	elsewhere.Serial = first.Serial
	require.NoError(t, s.CreateCertificate(ctx, elsewhere))
	assert.False(t, elsewhere.CreatedAt.IsZero(), "CreatedAt is stamped")

	list, err := s.ListCertificates(ctx, tid, did)
	require.NoError(t, err)
	require.Len(t, list, 2)
	assertCertificateEqual(t, first, list[0])
	assertCertificateEqual(t, second, list[1])

	none, err := s.ListCertificates(ctx, tid, id.NewDeviceID())
	require.NoError(t, err)
	assert.NotNil(t, none)
	assert.Empty(t, none)
}

func testCertificateInvalidInput(t *testing.T, s store.Store) {
	ctx := context.Background()

	tid, did := id.NewTenantID(), id.NewDeviceID()

	for name, mutate := range map[string]func(*pki.Certificate){
		"no tenant":      func(c *pki.Certificate) { c.TenantID = id.Nil },
		"no device":      func(c *pki.Certificate) { c.DeviceID = id.Nil },
		"bad serial":     func(c *pki.Certificate) { c.Serial = "NOT-HEX" },
		"no serial":      func(c *pki.Certificate) { c.Serial = "" },
		"no fingerprint": func(c *pki.Certificate) { c.FingerprintSHA256 = "" },
		"no window":      func(c *pki.Certificate) { c.NotAfter = time.Time{} },
	} {
		c := newCertificate(t, tid, did, time.Time{})
		mutate(c)
		require.ErrorIs(t, s.CreateCertificate(ctx, c), tether.ErrInvalidInput, name)
	}

	require.ErrorIs(t, s.CreateCertificate(ctx, nil), tether.ErrInvalidInput)
}

// A revoke stamps the record once; a second keeps the first time and reason.
// The revoked list holds the tenant's revoked certificates in RevokedAt
// order and nothing else.
func testCertificateRevoke(t *testing.T, s store.Store) {
	ctx := context.Background()

	tid, did := id.NewTenantID(), id.NewDeviceID()

	a := newCertificate(t, tid, did, stamp(0))
	b := newCertificate(t, tid, did, stamp(time.Second))
	live := newCertificate(t, tid, did, stamp(2*time.Second))
	other := newCertificate(t, id.NewTenantID(), did, stamp(0))

	for _, c := range []*pki.Certificate{a, b, live, other} {
		require.NoError(t, s.CreateCertificate(ctx, c))
	}

	none, err := s.ListRevokedCertificates(ctx, tid)
	require.NoError(t, err)
	assert.Empty(t, none)

	atB, atA := stamp(time.Hour), stamp(2*time.Hour)

	got, err := s.RevokeCertificate(ctx, tid, b.Serial, "lost", atB)
	require.NoError(t, err)
	require.NotNil(t, got.RevokedAt)
	assert.True(t, atB.Equal(*got.RevokedAt))
	assert.Equal(t, "lost", got.RevokedReason)
	assert.True(t, got.Revoked())

	got, err = s.RevokeCertificate(ctx, tid, b.Serial, "again", stamp(3*time.Hour))
	require.NoError(t, err)
	assert.True(t, atB.Equal(*got.RevokedAt), "the first revocation stands")
	assert.Equal(t, "lost", got.RevokedReason)

	_, err = s.RevokeCertificate(ctx, tid, a.Serial, "stolen", atA)
	require.NoError(t, err)

	_, err = s.RevokeCertificate(ctx, tid, newSerial(t), "x", atA)
	require.ErrorIs(t, err, tether.ErrNotFound)

	_, err = s.RevokeCertificate(ctx, id.NewTenantID(), live.Serial, "x", atA)
	require.ErrorIs(t, err, tether.ErrNotFound, "another tenant's serial")

	revoked, err := s.ListRevokedCertificates(ctx, tid)
	require.NoError(t, err)
	require.Len(t, revoked, 2)
	assert.Equal(t, b.Serial, revoked[0].Serial)
	assert.Equal(t, a.Serial, revoked[1].Serial)

	still, err := s.GetCertificate(ctx, tid, live.Serial)
	require.NoError(t, err)
	assert.Nil(t, still.RevokedAt)

	list, err := s.ListCertificates(ctx, tid, did)
	require.NoError(t, err)
	require.Len(t, list, 3)
	assert.NotNil(t, list[0].RevokedAt)
	assert.Nil(t, list[2].RevokedAt)
}
