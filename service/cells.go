package service

import (
	"context"
	"errors"
	"fmt"

	"github.com/muonoai/tether"
	"github.com/muonoai/tether/cell"
	"github.com/muonoai/tether/store"
	"github.com/muonoai/tether/tenant"
)

// CreateCellInput describes a cell to register. Name is required.
type CreateCellInput struct {
	Name            string
	ServerReference string
	Address         string
}

// UpdateCellInput patches a cell. A nil field is left unchanged.
type UpdateCellInput struct {
	ServerReference *string
	Address         *string
}

// Cells manages the control plane's cell registry: the cells a tenant can
// be placed in, and how a client reaches each.
type Cells struct {
	store store.Store
}

// NewCells returns a cell service over s.
func NewCells(s store.Store) *Cells {
	return &Cells{store: s}
}

// Create registers a cell. A malformed name, reference or address wraps
// tether.ErrInvalidInput, and a name already registered tether.ErrConflict.
func (s *Cells) Create(ctx context.Context, in CreateCellInput) (*cell.Cell, error) {
	c := &cell.Cell{Name: in.Name, ServerReference: in.ServerReference, Address: in.Address}

	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	if err := s.store.CreateCell(ctx, c); err != nil {
		return nil, err
	}

	return c, nil
}

// Get returns the cell with the given name.
func (s *Cells) Get(ctx context.Context, name string) (*cell.Cell, error) {
	return s.store.GetCell(ctx, name)
}

// List returns every cell, ordered by name.
func (s *Cells) List(ctx context.Context) ([]*cell.Cell, error) {
	return s.store.ListCells(ctx)
}

// Update applies the set fields of in to the cell.
func (s *Cells) Update(ctx context.Context, name string, in UpdateCellInput) (*cell.Cell, error) {
	c, err := s.store.GetCell(ctx, name)
	if err != nil {
		return nil, err
	}

	if in.ServerReference != nil {
		c.ServerReference = *in.ServerReference
	}

	if in.Address != nil {
		c.Address = *in.Address
	}

	if err := c.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	if err := s.store.UpdateCell(ctx, c); err != nil {
		return nil, err
	}

	return c, nil
}

// Delete removes the cell. It returns an error wrapping tether.ErrConflict
// while any tenant is placed in it: move them first.
func (s *Cells) Delete(ctx context.Context, name string) error {
	if err := cell.CheckName(name); err != nil {
		return fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	placed, err := s.store.ListTenants(ctx, tenant.ListFilter{Cell: name, Limit: 1})
	if err != nil {
		return err
	}

	if len(placed) > 0 {
		return fmt.Errorf("%w: cell %s still has tenants, %s among them", tether.ErrConflict, name, placed[0].ID)
	}

	return s.store.DeleteCell(ctx, name)
}

// checkCellRegistered returns an error wrapping tether.ErrInvalidInput when
// name is not a registered cell, so a tenant is never placed in a cell no
// node can redirect to.
func checkCellRegistered(ctx context.Context, s store.Store, name string) error {
	if err := cell.CheckName(name); err != nil {
		return fmt.Errorf("%w: %w", tether.ErrInvalidInput, err)
	}

	if _, err := s.GetCell(ctx, name); err != nil {
		if errors.Is(err, tether.ErrNotFound) {
			return fmt.Errorf("%w: cell %q is not registered", tether.ErrInvalidInput, name)
		}

		return err
	}

	return nil
}
