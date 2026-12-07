package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/muonoai/tether/broker"
	"github.com/muonoai/tether/id"
)

// moveCommand is the subcommand that moves a tenant between cells.
const moveCommand = "move-tenant"

// moveCallWait bounds each admin API call of a move. A release waits up to
// 30 seconds on its own, so this leaves it room.
const moveCallWait = 2 * time.Minute

// defaultBasePath is where the binary mounts the admin API, used when a
// --from or --to URL has no path.
const defaultBasePath = "/tether"

// moveUsage heads the subcommand's flag help.
const moveUsage = `usage: tether move-tenant --from URL --to URL [flags] TENANT [CELL]

Moves TENANT out of the cell of the node at --from into the cell of the node
at --to (CELL, when given, must be that cell): it places the tenant there,
releases it from the old cell and imports its retained messages into the new
one. Sessions and queued messages do not move. The admin token is read from
` + adminTokenEnv + `.

`

// retainedFile is what a move keeps on disk between the release and the
// import, so a failed import loses no retained message.
type retainedFile struct {
	Tenant   string                    `json:"tenant"`
	FromCell string                    `json:"from_cell"`
	ToCell   string                    `json:"to_cell"`
	Messages []broker.ReleasedRetained `json:"messages"`
}

// moveArgs is a parsed move-tenant command line.
type moveArgs struct {
	from, to   string
	file       string
	tenant     string
	cell       string
	importOnly bool
	dryRun     bool
}

// moveTenant is the move-tenant subcommand: args are the arguments after its
// name. Progress goes to stdout, usage and flag errors to stderr.
func moveTenant(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	ma, err := parseMoveArgs(args, stderr)
	if err != nil {
		return err
	}

	token := getenv(adminTokenEnv)

	to, err := newAdminClient(ma.to, token)
	if err != nil {
		return fmt.Errorf("tether: --to: %w", err)
	}

	if ma.importOnly {
		return importRetainedFile(ctx, to, ma, stdout)
	}

	from, err := newAdminClient(ma.from, token)
	if err != nil {
		return fmt.Errorf("tether: --from: %w", err)
	}

	return runMove(ctx, from, to, ma, stdout)
}

func parseMoveArgs(args []string, stderr io.Writer) (moveArgs, error) {
	fset := flag.NewFlagSet("tether "+moveCommand, flag.ContinueOnError)
	fset.SetOutput(stderr)
	fset.Usage = func() {
		fmt.Fprint(stderr, moveUsage)
		fset.PrintDefaults()
	}

	var ma moveArgs

	fset.StringVar(&ma.from, "from", "", "admin URL of a node of the cell the tenant leaves, e.g. http://east-1:8080")
	fset.StringVar(&ma.to, "to", "", "admin URL of a node of the cell the tenant moves to")
	fset.StringVar(&ma.file, "retained-file", "",
		"where the released retained messages wait for the import (default ./tether-move-<tenant>.json, removed once imported)")
	fset.BoolVar(&ma.importOnly, "import-only", false, "only import the retained file into --to, after a move whose import failed")
	fset.BoolVar(&ma.dryRun, "dry-run", false, "check both nodes and the tenant, print what would happen and change nothing")

	if err := fset.Parse(args); err != nil {
		return ma, err
	}

	rest := fset.Args()
	if len(rest) < 1 || len(rest) > 2 {
		fset.Usage()

		return ma, errors.New("tether: " + moveCommand + ": want TENANT and an optional CELL after the flags")
	}

	tid, err := id.ParseTenantID(rest[0])
	if err != nil {
		return ma, fmt.Errorf("tether: %s: tenant: %w", moveCommand, err)
	}

	ma.tenant = tid.String()

	if len(rest) == 2 {
		ma.cell = rest[1]
	}

	if ma.to == "" || (ma.from == "" && !ma.importOnly) {
		fset.Usage()

		return ma, errors.New("tether: " + moveCommand + ": --from and --to are required (--to alone with --import-only)")
	}

	if ma.file == "" {
		ma.file = "tether-move-" + ma.tenant + ".json"
	}

	return ma, nil
}

// runMove checks both nodes and the tenant, then places, releases and
// imports. Run again after a failure, it picks up where the last run
// stopped: a tenant already in the new cell is not placed again.
func runMove(ctx context.Context, from, to *adminClient, ma moveArgs, out io.Writer) error {
	if _, err := os.Stat(ma.file); err == nil {
		return fmt.Errorf("tether: %s exists: a move left retained messages there; import them with --import-only, "+
			"or remove the file", ma.file)
	} else if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("tether: %w", err)
	}

	fromCell, toCell, err := moveCells(ctx, from, to, ma.cell)
	if err != nil {
		return err
	}

	var tn struct {
		Cell string `json:"cell"`
	}

	if err = from.call(ctx, http.MethodGet, "/v1/tenants/"+ma.tenant, nil, &tn); err != nil {
		return fmt.Errorf("tether: read the tenant: %w", err)
	}

	current := tn.Cell
	if current == "" {
		current = from.defaultCell
	}

	place := true

	switch current {
	case fromCell:
	case toCell:
		place = false
	default:
		return fmt.Errorf("tether: the tenant lives in cell %q, not in %q (--from) or %q (--to)", current, fromCell, toCell)
	}

	if ma.dryRun {
		if place {
			fmt.Fprintf(out, "would place %s in %s, ", ma.tenant, toCell)
		} else {
			fmt.Fprintf(out, "%s is already in %s; would ", ma.tenant, toCell)
		}

		fmt.Fprintf(out, "release it from %s and import its retained messages into %s\n", fromCell, toCell)

		return nil
	}

	if place {
		if err = from.call(ctx, http.MethodPut, "/v1/tenants/"+ma.tenant+"/cell", map[string]string{"cell": toCell}, nil); err != nil {
			return fmt.Errorf("tether: place the tenant in %s: %w", toCell, err)
		}

		fmt.Fprintf(out, "placed %s in %s\n", ma.tenant, toCell)
	} else {
		fmt.Fprintf(out, "%s is already in %s\n", ma.tenant, toCell)
	}

	var rel struct {
		broker.Release

		Error string `json:"error"`
	}

	if err = from.call(ctx, http.MethodPost, "/v1/tenants/"+ma.tenant+"/release", nil, &rel); err != nil {
		return fmt.Errorf("tether: release the tenant from %s (nothing was deleted if this is a 409; run the command again): %w",
			fromCell, err)
	}

	fmt.Fprintf(out, "released from %s: %d sessions, %d retained messages, log purged: %t\n",
		fromCell, rel.Sessions, len(rel.Retained), rel.LogPurged)

	if len(rel.Retained) > 0 {
		rf := retainedFile{Tenant: ma.tenant, FromCell: fromCell, ToCell: toCell, Messages: rel.Retained}
		if err = writeRetainedFile(ma.file, rf); err != nil {
			return fmt.Errorf("tether: keep the released retained messages: %w (they are not in %s yet)", err, toCell)
		}

		if ierr := importRetained(ctx, to, rf, ma.file, out); ierr != nil {
			return ierr
		}
	}

	if rel.Error != "" {
		return fmt.Errorf("tether: the release from %s was incomplete, run the same command again to finish: %s", fromCell, rel.Error)
	}

	fmt.Fprintf(out, "moved %s from %s to %s\n", ma.tenant, fromCell, toCell)

	return nil
}

// moveCells asks each node for its cell and checks they make a move: both
// run placement, they are in different cells, and want (when set) is --to's.
func moveCells(ctx context.Context, from, to *adminClient, want string) (fromCell, toCell string, err error) {
	fp, err := from.placement(ctx)
	if err != nil {
		return "", "", fmt.Errorf("tether: --from: %w", err)
	}

	tp, err := to.placement(ctx)
	if err != nil {
		return "", "", fmt.Errorf("tether: --to: %w", err)
	}

	switch {
	case want != "" && want != tp.Cell:
		return "", "", fmt.Errorf("tether: --to is a node of cell %q, not %q", tp.Cell, want)
	case fp.Cell == tp.Cell:
		return "", "", fmt.Errorf("tether: --from and --to are both nodes of cell %q", tp.Cell)
	}

	return fp.Cell, tp.Cell, nil
}

// importRetainedFile is --import-only: it imports what a move left in the
// retained file into --to's cell, which must be the cell the file names.
func importRetainedFile(ctx context.Context, to *adminClient, ma moveArgs, out io.Writer) error {
	raw, err := os.ReadFile(filepath.Clean(ma.file))
	if err != nil {
		return fmt.Errorf("tether: %w", err)
	}

	var rf retainedFile
	if err = json.Unmarshal(raw, &rf); err != nil {
		return fmt.Errorf("tether: %s: %w", ma.file, err)
	}

	if rf.Tenant != ma.tenant {
		return fmt.Errorf("tether: %s holds tenant %s, not %s", ma.file, rf.Tenant, ma.tenant)
	}

	tp, err := to.placement(ctx)
	if err != nil {
		return fmt.Errorf("tether: --to: %w", err)
	}

	if tp.Cell != rf.ToCell {
		return fmt.Errorf("tether: --to is a node of cell %q, and %s is for cell %q", tp.Cell, ma.file, rf.ToCell)
	}

	if ma.dryRun {
		fmt.Fprintf(out, "would import %d retained messages into %s\n", len(rf.Messages), rf.ToCell)

		return nil
	}

	return importRetained(ctx, to, rf, ma.file, out)
}

// importRetained imports rf into its new cell and removes file once every
// message is there. On a failure the file stays for --import-only.
func importRetained(ctx context.Context, to *adminClient, rf retainedFile, file string, out io.Writer) error {
	var res struct {
		Imported int    `json:"imported"`
		Error    string `json:"error"`
	}

	err := to.call(ctx, http.MethodPost, "/v1/tenants/"+rf.Tenant+"/retained/import",
		map[string]any{"messages": rf.Messages}, &res)
	if err == nil && res.Error != "" {
		err = errors.New(res.Error)
	}

	if err != nil {
		return fmt.Errorf("tether: import the retained messages into %s: %w; they are kept in %s, "+
			"run again with --import-only to finish", rf.ToCell, err, file)
	}

	fmt.Fprintf(out, "imported %d of %d retained messages into %s (a topic already retained there keeps its message)\n",
		res.Imported, len(rf.Messages), rf.ToCell)

	if err = os.Remove(file); err != nil {
		return fmt.Errorf("tether: the import is done, but %w", err)
	}

	return nil
}

// writeRetainedFile writes rf to a new file only its owner can read: the
// payloads are the tenant's data.
func writeRetainedFile(path string, rf retainedFile) error {
	raw, err := json.MarshalIndent(rf, "", "  ")
	if err != nil {
		return err
	}

	f, err := os.OpenFile(filepath.Clean(path), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}

	if _, err = f.Write(append(raw, '\n')); err != nil {
		_ = f.Close()

		return err
	}

	return f.Close()
}

// adminClient calls one node's admin API.
type adminClient struct {
	base  string
	token string
	http  *http.Client

	// defaultCell is the deployment's default cell, once placement has
	// been read.
	defaultCell string
}

// newAdminClient takes a node's admin URL: an http or https origin, with the
// API's base path or none, in which case it is /tether.
func newAdminClient(raw, token string) (*adminClient, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}

	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("%q is not an http or https URL", raw)
	}

	u.Path = strings.TrimSuffix(u.Path, "/")
	if u.Path == "" {
		u.Path = defaultBasePath
	}

	u.RawQuery, u.Fragment = "", ""

	return &adminClient{base: u.String(), token: token, http: &http.Client{Timeout: moveCallWait}}, nil
}

// nodePlacement is GET /v1/placement.
type nodePlacement struct {
	Enabled     bool   `json:"enabled"`
	Cell        string `json:"cell"`
	DefaultCell string `json:"default_cell"`
}

func (c *adminClient) placement(ctx context.Context) (*nodePlacement, error) {
	var p nodePlacement
	if err := c.call(ctx, http.MethodGet, "/v1/placement", nil, &p); err != nil {
		return nil, fmt.Errorf("read the node's cell: %w", err)
	}

	if !p.Enabled {
		return nil, fmt.Errorf("the node at %s runs without placement, so it has no cell", c.base)
	}

	c.defaultCell = p.DefaultCell

	return &p, nil
}

// call sends in as JSON (when not nil) and decodes a 2xx answer into out
// (when not nil). Any other status is an error carrying the answer's body.
func (c *adminClient) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader

	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}

		body = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}

	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return err
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 512 {
			msg = msg[:512] + "..."
		}

		return fmt.Errorf("%s %s: %s: %s", method, path, resp.Status, msg)
	}

	if out == nil || len(raw) == 0 {
		return nil
	}

	return json.Unmarshal(raw, out)
}
