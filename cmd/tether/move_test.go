package main

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	pahov3 "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/placement"
)

// twoCells starts a node of cell east and one of cell west on one SQLite
// file, the control plane they share, with east the default cell and both
// cells registered.
func twoCells(t *testing.T) (*started, *started) {
	t.Helper()

	east := testConfig(t)
	east.Tether.Placement = placement.Config{Enabled: true, Cell: "east", DefaultCell: "east", SweepInterval: 50 * time.Millisecond}

	west := testConfig(t)
	west.Server.SQLitePath = east.Server.SQLitePath
	west.Tether.Placement = east.Tether.Placement
	west.Tether.Placement.Cell = "west"

	e := start(t, east, testToken, false)
	w := start(t, west, testToken, false)

	for _, name := range []string{"east", "west"} {
		e.do(t, http.MethodPost, "/tether/v1/cells", testToken, map[string]any{"name": name}, http.StatusCreated)
	}

	return e, w
}

// moveEnv is the environment of a move-tenant run.
func moveEnv(key string) string {
	if key == adminTokenEnv {
		return testToken
	}

	return ""
}

// A tenant of east with a retained message and a connected client is moved
// to west by the command: the client is disconnected, the tenant lives in
// west, the retained message is there and no longer in east, the file the
// messages waited in is gone, and the same device connects to west and gets
// the message. A second run finds the move done and changes nothing.
func TestMoveTenantCommand(t *testing.T) {
	east, west := twoCells(t)

	tid := east.tenant(t)
	east.role(t, tid, "all", []string{"#"}, []string{"#"})
	user, pass := east.device(t, tid, "d1", "all")

	lost := make(chan struct{}, 1)

	c := east.dial(t, east.ext.Broker().Addr().String(), "dev-1", user, pass)
	tok := c.Publish("lights/hall", 1, true, "on")
	require.True(t, tok.WaitTimeout(waitTimeout))
	require.NoError(t, tok.Error())

	retained := east.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", testToken, nil, http.StatusOK)
	require.Len(t, retained["items"], 1)

	opts := pahov3.NewClientOptions().
		AddBroker("tcp://" + east.ext.Broker().Addr().String()).
		SetClientID("dev-2").SetUsername(user).SetPassword(pass).
		SetProtocolVersion(4).SetAutoReconnect(false).SetConnectTimeout(waitTimeout).
		SetConnectionLostHandler(func(pahov3.Client, error) { lost <- struct{}{} })
	watcher := pahov3.NewClient(opts)
	tok = watcher.Connect()
	require.True(t, tok.WaitTimeout(waitTimeout))
	require.NoError(t, tok.Error())

	file := filepath.Join(t.TempDir(), "move.json")
	args := []string{moveCommand, "--from", east.srv.URL, "--to", west.srv.URL, "--retained-file", file, tid}

	var out, errOut bytes.Buffer

	require.NoError(t, run(append([]string{}, args...), moveEnv, &out, &errOut), "stdout: %s\nstderr: %s", &out, &errOut)
	assert.Contains(t, out.String(), "placed "+tid+" in west")
	assert.Contains(t, out.String(), "imported 1 of 1 retained messages into west")

	select {
	case <-lost:
	case <-time.After(waitTimeout):
		t.Fatal("the move did not disconnect the tenant's client in east")
	}

	tn := west.do(t, http.MethodGet, "/tether/v1/tenants/"+tid, testToken, nil, http.StatusOK)
	assert.Equal(t, "west", tn["cell"])

	retained = west.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", testToken, nil, http.StatusOK)
	require.Len(t, retained["items"], 1)
	assert.Equal(t, "lights/hall", retained["items"].([]any)[0].(map[string]any)["topic"])

	retained = east.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", testToken, nil, http.StatusOK)
	assert.Empty(t, retained["items"], "the release took the retained message out of east")

	_, err := os.Stat(file)
	require.ErrorIs(t, err, os.ErrNotExist, "the file is removed once the import is done")

	msgs := make(chan [2]string, 1)
	moved := west.dial(t, west.ext.Broker().Addr().String(), "dev-1", user, pass)
	subscribe(t, moved, "lights/#", msgs)

	select {
	case m := <-msgs:
		assert.Equal(t, [2]string{"lights/hall", "on"}, m)
	case <-time.After(waitTimeout):
		t.Fatal("the retained message did not reach a subscriber in west")
	}

	out.Reset()
	require.NoError(t, run(append([]string{}, args...), moveEnv, &out, &errOut))
	assert.Contains(t, out.String(), tid+" is already in west")
	assert.Contains(t, out.String(), "released from east: 0 sessions, 0 retained messages")
}

// The command checks both nodes and the tenant before it changes anything.
func TestMoveTenantRefuses(t *testing.T) {
	east, west := twoCells(t)
	tid := east.tenant(t)

	try := func(args ...string) error {
		var out, errOut bytes.Buffer

		return run(append([]string{moveCommand}, args...), moveEnv, &out, &errOut)
	}

	require.ErrorContains(t, try("--from", east.srv.URL, "--to", east.srv.URL, tid), `both nodes of cell "east"`)
	require.ErrorContains(t, try("--from", east.srv.URL, "--to", west.srv.URL, tid, "north"), `--to is a node of cell "west", not "north"`)
	require.ErrorContains(t, try("--to", west.srv.URL, tid), "--from and --to are required")
	require.ErrorContains(t, try("--from", east.srv.URL, "--to", west.srv.URL, "tdev_01h455vb4pex5vsknk084sn02q"), "tenant")
	require.ErrorContains(t, try("--from", "ftp://east", "--to", west.srv.URL, tid), "not an http or https URL")

	var out, errOut bytes.Buffer

	require.NoError(t, run([]string{moveCommand, "--dry-run", "--from", east.srv.URL, "--to", west.srv.URL, tid}, moveEnv, &out, &errOut))
	assert.Contains(t, out.String(), "would place "+tid+" in west")

	tn := east.do(t, http.MethodGet, "/tether/v1/tenants/"+tid, testToken, nil, http.StatusOK)
	assert.Equal(t, "east", tn["cell"], "a dry run changes nothing")

	file := filepath.Join(t.TempDir(), "left.json")
	require.NoError(t, os.WriteFile(file, []byte("{}"), 0o600))
	require.ErrorContains(t, try("--from", east.srv.URL, "--to", west.srv.URL, "--retained-file", file, tid), "--import-only")

	require.ErrorContains(t, run([]string{moveCommand, "--from", east.srv.URL, "--to", west.srv.URL, tid},
		func(string) string { return "" }, &out, &errOut), "401")
}

// --import-only finishes a move whose import failed, from the file the
// release left, and checks the file is for --to's cell.
func TestMoveTenantImportOnly(t *testing.T) {
	east, west := twoCells(t)
	tid := east.tenant(t)

	east.do(t, http.MethodPut, "/tether/v1/tenants/"+tid+"/cell", testToken, map[string]any{"cell": "west"}, http.StatusOK)

	file := filepath.Join(t.TempDir(), "left.json")
	require.NoError(t, writeRetainedFile(file, retainedFile{
		Tenant: tid, FromCell: "east", ToCell: "west",
		Messages: []broker.ReleasedRetained{{Topic: "a/b", Payload: []byte("x"), QoS: 1}},
	}))

	var out, errOut bytes.Buffer

	require.ErrorContains(t, run([]string{moveCommand, "--import-only", "--to", east.srv.URL, "--retained-file", file, tid},
		moveEnv, &out, &errOut), `is for cell "west"`)

	require.NoError(t, run([]string{moveCommand, "--import-only", "--to", west.srv.URL, "--retained-file", file, tid},
		moveEnv, &out, &errOut))
	assert.Contains(t, out.String(), "imported 1 of 1")

	retained := west.do(t, http.MethodGet, "/tether/v1/tenants/"+tid+"/retained", testToken, nil, http.StatusOK)
	require.Len(t, retained["items"], 1)

	_, err := os.Stat(file)
	require.ErrorIs(t, err, os.ErrNotExist)
}
