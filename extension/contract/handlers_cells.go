package contract

import (
	"context"

	dashcontract "github.com/xraph/forge/extensions/dashboard/contract"

	"github.com/muonoai/tether/api"
	"github.com/muonoai/tether/audit"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/service"
	"github.com/muonoai/tether/tenant"
)

// manageCells is what a tenant user is refused on every cell intent and on
// tenants.place: where tenants live is the operators' to decide.
const manageCells = "managing cells"

// cellServices is services with the cell registry, which a host may leave
// out of api.Services (the extension always sets it). Without it the cell
// intents answer UNAVAILABLE.
func cellServices(sp ServicesProvider) (*api.Services, error) {
	s, err := services(sp)
	if err != nil {
		return nil, err
	}

	if s.Cells == nil {
		return nil, &dashcontract.Error{Code: dashcontract.CodeUnavailable, Message: "this node has no cell registry"}
	}

	return s, nil
}

// cellsListHandler is cells.list: the answering node's placement and every
// registered cell, marked with the node's own and the default one.
func cellsListHandler(sp ServicesProvider) handlerFunc[struct{}, CellList] {
	return func(ctx context.Context, _ struct{}, _ dashcontract.Principal) (CellList, error) {
		s, err := cellServices(sp)
		if err != nil {
			return CellList{}, err
		}

		cs, err := s.Cells.List(ctx)
		if err != nil {
			return CellList{}, fail(s, "list cells", err)
		}

		pl := nodePlacement(s)

		items := make([]Cell, 0, len(cs))
		for _, c := range cs {
			items = append(items, fromCell(c, pl))
		}

		return CellList{Placement: pl, Items: items}, nil
	}
}

// cellsTenantsHandler is cells.tenants: the tenants placed in a registered
// cell, paged like tenants.list.
func cellsTenantsHandler(sp ServicesProvider) handlerFunc[CellTenantsInput, TenantList] {
	return func(ctx context.Context, in CellTenantsInput, _ dashcontract.Principal) (TenantList, error) {
		s, err := cellServices(sp)
		if err != nil {
			return TenantList{}, err
		}

		if rerr := required("name", in.Name); rerr != nil {
			return TenantList{}, rerr
		}

		limit, offset, err := page(in.Limit, in.Offset)
		if err != nil {
			return TenantList{}, err
		}

		if _, err = s.Cells.Get(ctx, in.Name); err != nil {
			return TenantList{}, fail(s, "get cell", err)
		}

		ts, err := s.Tenants.List(ctx, tenant.ListFilter{Cell: in.Name, Limit: limit, Offset: offset})
		if err != nil {
			return TenantList{}, fail(s, "list tenants", err)
		}

		items := make([]Tenant, 0, len(ts))
		for _, t := range ts {
			items = append(items, fromTenant(t))
		}

		return TenantList{Items: items, Limit: limit, Offset: offset}, nil
	}
}

func cellsCreateHandler(sp ServicesProvider) handlerFunc[CreateCellInput, Cell] {
	return func(ctx context.Context, in CreateCellInput, _ dashcontract.Principal) (Cell, error) {
		s, err := cellServices(sp)
		if err != nil {
			return Cell{}, err
		}

		c, err := s.Cells.Create(ctx, service.CreateCellInput{
			Name: in.Name, ServerReference: in.ServerReference, Address: in.Address,
		})
		if err != nil {
			return Cell{}, fail(s, "create cell", err)
		}

		return fromCell(c, nodePlacement(s)), nil
	}
}

func cellsUpdateHandler(sp ServicesProvider) handlerFunc[UpdateCellInput, Cell] {
	return func(ctx context.Context, in UpdateCellInput, _ dashcontract.Principal) (Cell, error) {
		s, err := cellServices(sp)
		if err != nil {
			return Cell{}, err
		}

		if rerr := required("name", in.Name); rerr != nil {
			return Cell{}, rerr
		}

		c, err := s.Cells.Update(ctx, in.Name, service.UpdateCellInput{
			ServerReference: in.ServerReference, Address: in.Address,
		})
		if err != nil {
			return Cell{}, fail(s, "update cell", err)
		}

		return fromCell(c, nodePlacement(s)), nil
	}
}

// cellsDeleteHandler is cells.delete: CONFLICT while a tenant is placed in
// the cell.
func cellsDeleteHandler(sp ServicesProvider) handlerFunc[CellRef, Ack] {
	return func(ctx context.Context, in CellRef, _ dashcontract.Principal) (Ack, error) {
		s, err := cellServices(sp)
		if err != nil {
			return Ack{}, err
		}

		if rerr := required("name", in.Name); rerr != nil {
			return Ack{}, rerr
		}

		if err = s.Cells.Delete(ctx, in.Name); err != nil {
			return Ack{}, fail(s, "delete cell", err)
		}

		return Ack{OK: true}, nil
	}
}

// tenantsPlaceHandler is tenants.place, the first step of a move: it
// records the tenant's new cell and hands it to the broker, which
// disconnects the tenant's clients here with 0x9D server moved when this
// node is not in that cell. The old cell keeps the tenant's sessions and
// retained messages until it is released there (POST
// /v1/tenants/{id}/release, or tether move-tenant), which the dashboard
// does not do: it may not be served by a node of the old cell.
func tenantsPlaceHandler(sp ServicesProvider) handlerFunc[PlaceTenantInput, Tenant] {
	return func(ctx context.Context, in PlaceTenantInput, _ dashcontract.Principal) (Tenant, error) {
		s, err := cellServices(sp)
		if err != nil {
			return Tenant{}, err
		}

		if rerr := required("cell", in.Cell); rerr != nil {
			return Tenant{}, rerr
		}

		t, err := loadTenant(ctx, s, in.TenantID)
		if err != nil {
			return Tenant{}, err
		}

		placed, err := s.Tenants.Place(ctx, t.ID, in.Cell)
		if err != nil {
			return Tenant{}, fail(s, "place tenant", err)
		}

		s.Broker.UpdateTenant(s.Tenants.Effective(ctx, placed))

		return fromTenant(placed), nil
	}
}

// nodePlacement is the answering node's Placement.
func nodePlacement(s *api.Services) Placement {
	var pl Placement
	pl.Cell, pl.DefaultCell, pl.Enabled = s.Broker.NodeCell()

	return pl
}

func fromCell(c *cell.Cell, pl Placement) Cell {
	return Cell{
		Name:            c.Name,
		ServerReference: c.ServerReference,
		Address:         c.Address,
		Self:            pl.Enabled && c.Name == pl.Cell,
		Default:         pl.Enabled && c.Name == pl.DefaultCell,
		CreatedAt:       c.CreatedAt,
		UpdatedAt:       c.UpdatedAt,
	}
}

// The audit events of the cell commands, the REST API's shapes.

func cellCreated(in CreateCellInput, _ Cell) audit.Event {
	return audit.Event{Action: audit.ActionCellCreate, Meta: audit.Target(in.Name)}
}

func cellUpdated(in UpdateCellInput, _ Cell) audit.Event {
	return audit.Event{Action: audit.ActionCellUpdate, Meta: audit.Target(in.Name)}
}

func cellDeleted(in CellRef, _ Ack) audit.Event {
	return audit.Event{Action: audit.ActionCellDelete, Meta: audit.Target(in.Name)}
}

func tenantPlaced(in PlaceTenantInput, _ Tenant) audit.Event {
	meta := audit.Target(in.TenantID)
	meta["cell"] = in.Cell

	return audit.Event{Action: audit.ActionTenantPlace, TenantID: in.TenantID, Meta: meta}
}
