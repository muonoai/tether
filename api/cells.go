package api

import (
	"errors"
	"net/http"

	"github.com/xraph/forge"

	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/tenant"
)

// createCellRequest is the body of POST /v1/cells.
type createCellRequest struct {
	Name            string `json:"name"`
	ServerReference string `json:"server_reference,omitempty"`
	Address         string `json:"address,omitempty"`
}

// cellPath binds the cell name of a path.
type cellPath struct {
	Cell string `path:"cell"`
}

// updateCellRequest is PATCH /v1/cells/:cell. Absent fields stay as they are.
type updateCellRequest struct {
	Cell            string  `path:"cell"`
	ServerReference *string `json:"server_reference"`
	Address         *string `json:"address"`
}

// placeTenantRequest is PUT /v1/tenants/:tenantId/cell.
type placeTenantRequest struct {
	TenantID string `path:"tenantId"`
	Cell     string `json:"cell"`
}

func (a *API) registerCells(r forge.Router) error {
	if a.Cells == nil {
		return nil
	}

	g := r.Group("/v1/cells", forge.WithGroupTags("cells"))
	t := r.Group("/v1/tenants/:tenantId", forge.WithGroupTags("tenants"))

	return errors.Join(
		g.POST("", audited(a, cellCreated, a.createCell), forge.WithName("createCell"),
			forge.WithSummary("Register a cell")),
		g.GET("", a.listCells, forge.WithName("listCells"), forge.WithSummary("List cells")),
		g.GET("/:cell", a.getCell, forge.WithName("getCell"), forge.WithSummary("Get a cell")),
		g.PATCH("/:cell", audited(a, cellUpdated, a.updateCell), forge.WithName("updateCell"),
			forge.WithSummary("Update a cell's server reference or address")),
		g.DELETE("/:cell", audited(a, cellDeleted, a.deleteCell), forge.WithName("deleteCell"),
			forge.WithSummary("Delete a cell no tenant is placed in")),
		g.GET("/:cell/tenants", a.listCellTenants, forge.WithName("listCellTenants"),
			forge.WithSummary("List the tenants placed in a cell")),
		t.PUT("/cell", audited(a, tenantPlaced, a.placeTenant), forge.WithName("placeTenant"),
			forge.WithSummary("Place a tenant in a cell, moving it out of the one it is in")),
	)
}

func (a *API) createCell(c forge.Context, req *createCellRequest) (*empty, error) {
	created, err := a.Cells.Create(c.Context(), service.CreateCellInput{
		Name: req.Name, ServerReference: req.ServerReference, Address: req.Address,
	})
	if err != nil {
		return nil, a.fail("create cell", err)
	}

	return written(c.JSON(http.StatusCreated, created))
}

func (a *API) listCells(c forge.Context, _ *empty) (*list[*cell.Cell], error) {
	cs, err := a.Cells.List(c.Context())
	if err != nil {
		return nil, a.fail("list cells", err)
	}

	out := items(cs)

	return &out, nil
}

func (a *API) getCell(c forge.Context, req *cellPath) (*cell.Cell, error) {
	got, err := a.Cells.Get(c.Context(), req.Cell)
	if err != nil {
		return nil, a.fail("get cell", err)
	}

	return got, nil
}

func (a *API) updateCell(c forge.Context, req *updateCellRequest) (*cell.Cell, error) {
	updated, err := a.Cells.Update(c.Context(), req.Cell, service.UpdateCellInput{
		ServerReference: req.ServerReference, Address: req.Address,
	})
	if err != nil {
		return nil, a.fail("update cell", err)
	}

	return updated, nil
}

func (a *API) deleteCell(c forge.Context, req *cellPath) (*empty, error) {
	if err := a.Cells.Delete(c.Context(), req.Cell); err != nil {
		return nil, a.fail("delete cell", err)
	}

	return written(c.NoContent(http.StatusNoContent))
}

// cellTenantsRequest is GET /v1/cells/:cell/tenants.
type cellTenantsRequest struct {
	Cell   string `path:"cell"`
	Limit  int    `query:"limit" optional:"true"`
	Offset int    `query:"offset" optional:"true"`
}

func (a *API) listCellTenants(c forge.Context, req *cellTenantsRequest) (*list[*tenant.Tenant], error) {
	limit, offset, err := page(&pageRequest{Limit: req.Limit, Offset: req.Offset})
	if err != nil {
		return nil, mapError(err)
	}

	if _, err = a.Cells.Get(c.Context(), req.Cell); err != nil {
		return nil, a.fail("get cell", err)
	}

	ts, err := a.Tenants.List(c.Context(), tenant.ListFilter{Cell: req.Cell, Limit: limit, Offset: offset})
	if err != nil {
		return nil, a.fail("list tenants", err)
	}

	out := items(ts)

	return &out, nil
}

// placeTenant records the tenant's new cell and hands it to the broker,
// which disconnects its clients here with 0x9D server moved when this node
// is not in that cell. The nodes of other cells learn of the move from
// their own placement sweep (placement.Sweeper) or their tenant cache.
func (a *API) placeTenant(c forge.Context, req *placeTenantRequest) (*tenant.Tenant, error) {
	tn, err := a.tenant(c, req.TenantID)
	if err != nil {
		return nil, err
	}

	placed, err := a.Tenants.Place(c.Context(), tn.ID, req.Cell)
	if err != nil {
		return nil, a.fail("place tenant", err)
	}

	a.Broker.UpdateTenant(a.Tenants.Effective(c.Context(), placed))

	return placed, nil
}

func cellCreated(req *createCellRequest) audit.Event {
	return audit.Event{Action: audit.ActionCellCreate, Meta: audit.Target(req.Name)}
}

func cellUpdated(req *updateCellRequest) audit.Event {
	return audit.Event{Action: audit.ActionCellUpdate, Meta: audit.Target(req.Cell)}
}

func cellDeleted(req *cellPath) audit.Event {
	return audit.Event{Action: audit.ActionCellDelete, Meta: audit.Target(req.Cell)}
}

func tenantPlaced(req *placeTenantRequest) audit.Event {
	meta := audit.Target(req.TenantID)
	meta["cell"] = req.Cell

	return audit.Event{Action: audit.ActionTenantPlace, TenantID: req.TenantID, Meta: meta}
}
