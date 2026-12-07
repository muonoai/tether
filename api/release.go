package api

import (
	"errors"
	"net/http"

	"github.com/xraph/forge"

	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/broker"
)

// releaseBody is the answer of POST /v1/tenants/:tenantId/release: what was
// taken out of this cell, and Error when a step failed (run it again).
type releaseBody struct {
	broker.Release

	Error string `json:"error,omitempty"`
}

// importRetainedRequest is POST /v1/tenants/:tenantId/retained/import: the
// retained messages a release handed back (payloads in base64).
type importRetainedRequest struct {
	TenantID string                    `path:"tenantId"`
	Messages []broker.ReleasedRetained `json:"messages"`
}

// placementBody is the answer of GET /v1/placement: the cell of the node
// that answered.
type placementBody struct {
	// Enabled is false on a deployment of one cell, where Cell and
	// DefaultCell are empty.
	Enabled     bool   `json:"enabled"`
	Cell        string `json:"cell,omitempty"`
	DefaultCell string `json:"default_cell,omitempty"`
}

// importBody is the answer of an import.
type importBody struct {
	Imported int    `json:"imported"`
	Error    string `json:"error,omitempty"`
}

func (a *API) registerRelease(r forge.Router) error {
	if a.Cells == nil {
		return nil
	}

	g := r.Group("/v1/tenants/:tenantId", forge.WithGroupTags("cells"))

	return errors.Join(
		r.GET("/v1/placement", a.placement, forge.WithName("getPlacement"), forge.WithTags("cells"),
			forge.WithSummary("The cell of the node that answers, and the deployment's default cell")),
		g.POST("/release", audited(a, tenantReleased, a.releaseTenant), forge.WithName("releaseTenant"),
			forge.WithSummary("Drop what a moved tenant left in this node's cell, returning its retained messages")),
		g.POST("/retained/import", audited(a, retainedImported, a.importRetained), forge.WithName("importRetained"),
			forge.WithSummary("Retain a released tenant's messages in its new cell, keeping newer ones")),
	)
}

// placement tells a caller which cell it reached, so a tool moving a tenant
// can check it is talking to the cell it means before it releases anything.
func (a *API) placement(_ forge.Context, _ *empty) (*placementBody, error) {
	c, def, ok := a.Broker.NodeCell()

	return &placementBody{Enabled: ok, Cell: c, DefaultCell: def}, nil
}

// releaseTenant runs on a node of the cell the tenant left. The tenant is
// read from the store, so this node acts on where it lives now: a tenant
// that still lives here is 409 and nothing is touched.
func (a *API) releaseTenant(c forge.Context, req *tenantPath) (*releaseBody, error) {
	if !a.Broker.Running() {
		return nil, errUnavailable()
	}

	tn, err := a.tenant(c, req.TenantID)
	if err != nil {
		return nil, err
	}

	rel, err := a.Broker.ReleaseTenant(c.Context(), tn)
	if rel == nil {
		return nil, a.brokerFail("release tenant", err)
	}

	out := &releaseBody{Release: *rel}
	if err != nil {
		a.Logger.Error("tether/api: release incomplete", "tenant", req.TenantID, "error", err)

		out.Error = "release incomplete, run it again: " + err.Error()
	}

	return out, nil
}

// importRetained runs on a node of the tenant's new cell.
func (a *API) importRetained(c forge.Context, req *importRetainedRequest) (*importBody, error) {
	if !a.Broker.Running() {
		return nil, errUnavailable()
	}

	tn, err := a.tenant(c, req.TenantID)
	if err != nil {
		return nil, err
	}

	if home, here := a.Broker.HomeCell(tn); !here {
		return nil, forge.NewHTTPError(http.StatusConflict, "tenant lives in cell "+home)
	}

	n, err := a.Broker.ImportRetained(c.Context(), tn, req.Messages)

	out := &importBody{Imported: n}
	if err != nil {
		out.Error = err.Error()
	}

	return out, nil
}

func tenantReleased(req *tenantPath) audit.Event {
	return audit.Event{Action: audit.ActionTenantRelease, TenantID: req.TenantID, Meta: audit.Target(req.TenantID)}
}

func retainedImported(req *importRetainedRequest) audit.Event {
	meta := audit.Target(req.TenantID)
	meta["messages"] = len(req.Messages)

	return audit.Event{Action: audit.ActionRetainedImport, TenantID: req.TenantID, Meta: meta}
}
