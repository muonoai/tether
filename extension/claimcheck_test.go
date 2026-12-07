package extension_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/xraph/trove"
	"github.com/xraph/trove/driver"
	"github.com/xraph/trove/drivers/memdriver"

	"github.com/muonoai/tether/cluster/clustertest"
	"github.com/muonoai/tether/extension"
)

func claimKey(t *testing.T) string {
	t.Helper()

	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)

	return base64.StdEncoding.EncodeToString(key)
}

func memTrove(t *testing.T) *trove.Trove {
	t.Helper()

	drv := memdriver.New()
	require.NoError(t, drv.Open(t.Context(), "mem://"))

	tr, err := trove.Open(drv)
	require.NoError(t, err)

	t.Cleanup(func() { _ = tr.Close(context.Background()) })

	return tr
}

// The claim-check needs a trove and a cell; Start says which is missing.
func TestStartRefusesClaimCheckWithoutTroveOrCell(t *testing.T) {
	on := extension.ClaimCheckConfig{Enabled: true, EncryptionKey: claimKey(t)}

	err := startBare(t, extension.WithCluster(externalCell(clustertest.Start(t, 1))), extension.WithClaimCheck(on))
	require.ErrorIs(t, err, extension.ErrTroveRequired)

	err = startBare(t, extension.WithTrove(memTrove(t)), extension.WithClaimCheck(on))
	require.ErrorContains(t, err, "claim_check needs cluster.enabled")
}

// Through the whole stack: a device's QoS 1 message over the threshold is
// delivered whole, and trove holds it, encrypted, in the claim bucket.
func TestClaimCheckThroughExtension(t *testing.T) {
	tr := memTrove(t)

	e := startApp(t, newApp(t), false, extension.WithInsecureAdminRoutes(), extension.WithBrokerConfig(loopback()),
		extension.WithCluster(externalCell(clustertest.Start(t, 1))), extension.WithTrove(tr),
		extension.WithClaimCheck(extension.ClaimCheckConfig{Enabled: true, Threshold: 1024, EncryptionKey: claimKey(t)}))

	tid := e.tenant()
	e.role(tid, "sensor", []string{"t/#"}, []string{"t/#"})

	c, err := e.connect(e.device(tid, "sensor"), "dev")
	require.NoError(t, err)

	c.subscribe(t, "t/#")

	payload := "reading:" + strings.Repeat("21.5;", 2000)
	c.publish(t, "t/big", payload)
	require.Equal(t, [2]string{"t/big", payload}, c.next(t))

	it, err := tr.List(t.Context(), extension.DefaultClaimBucket, driver.WithPrefix("log/"))
	require.NoError(t, err)

	objs, err := it.All(t.Context())
	require.NoError(t, err)
	require.Len(t, objs, 1)
	require.Contains(t, objs[0].Key, "/"+tid+"/")

	obj, err := tr.Get(t.Context(), extension.DefaultClaimBucket, objs[0].Key)
	require.NoError(t, err)

	defer func() { _ = obj.Close() }()

	var stored bytes.Buffer
	_, err = stored.ReadFrom(obj)
	require.NoError(t, err)
	require.NotContains(t, stored.String(), "reading:")
}
