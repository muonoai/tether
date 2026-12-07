// Package cell defines the Tether cell model and its store interface: the
// control plane's record of each cell a tenant can be placed in.
//
// A cell is a group of broker nodes sharing one NATS cluster (package
// cluster). Every tenant lives in exactly one cell, named by tenant.Cell, and
// the record here says how a client finds that cell: the MQTT 5 Server
// Reference a node of another cell redirects it to, and the address an SNI
// router forwards its TLS connection to.
package cell

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// MaxNameLength is the longest cell name, the same limit cluster.Config.Cell
// has: the name is part of every stream and bucket name of the cell.
const MaxNameLength = 16

// Cell is one cell of the deployment.
type Cell struct {
	// Name is the cell's name, the cluster.cell its nodes are configured
	// with: 1 to 16 lowercase letters and digits.
	Name string `json:"name"`

	// ServerReference is what a node of another cell sends a 5.0 client of
	// this cell's tenants in the Server Reference property of a redirect
	// (CONNACK 0x9C, DISCONNECT 0x9D), usually "host:port" of the cell's
	// public MQTT endpoint. MQTT leaves its format to the deployment. Empty
	// sends the redirect without a reference.
	ServerReference string `json:"server_reference,omitempty"`

	// Address is the host:port an SNI router (package placement) forwards a
	// TLS connection for one of this cell's tenants to: the cell's own load
	// balancer or its nodes' TLS listener. Empty leaves the cell out of the
	// router.
	Address string `json:"address,omitempty"`

	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// CheckName reports whether name can name a cell: 1 to 16 lowercase letters
// and digits. The error names the problem and is not a tether sentinel; the
// caller wraps it with tether.ErrInvalidInput.
func CheckName(name string) error {
	if name == "" {
		return errors.New("cell name is required")
	}

	if len(name) > MaxNameLength {
		return fmt.Errorf("cell name is %d bytes, the limit is %d", len(name), MaxNameLength)
	}

	for i := range len(name) {
		c := name[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return fmt.Errorf("cell name %q may only hold lowercase letters and digits", name)
		}
	}

	return nil
}

// Validate reports whether c can be stored: it must be non-nil with a valid
// name, and its reference and address must hold no control characters. The
// returned error is not a tether sentinel; a store wraps it with
// tether.ErrInvalidInput.
func (c *Cell) Validate() error {
	if c == nil {
		return errors.New("cell is required")
	}

	if err := CheckName(c.Name); err != nil {
		return err
	}

	if hasControl(c.ServerReference) {
		return errors.New("server_reference must not hold control characters")
	}

	if hasControl(c.Address) || strings.ContainsRune(c.Address, ' ') {
		return errors.New("address must not hold spaces or control characters")
	}

	return nil
}

func hasControl(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// Store persists cells.
//
// Errors wrap the sentinels in the root tether package: a missing cell wraps
// tether.ErrNotFound, an existing name on Create wraps tether.ErrConflict,
// and an invalid record wraps tether.ErrInvalidInput.
type Store interface {
	// CreateCell stores c. It sets CreatedAt and UpdatedAt on c when they
	// are zero, and normalises set ones to UTC at microsecond precision.
	CreateCell(ctx context.Context, c *Cell) error

	// GetCell returns the cell with the given name.
	GetCell(ctx context.Context, name string) (*Cell, error)

	// UpdateCell replaces the stored cell named c.Name with c, keeps the
	// stored CreatedAt and sets UpdatedAt to now, writing both back to c.
	UpdateCell(ctx context.Context, c *Cell) error

	// DeleteCell removes the cell. It does not look at the tenants placed in
	// it; the service layer refuses to delete a cell that still has any.
	DeleteCell(ctx context.Context, name string) error

	// ListCells returns every cell ordered by name.
	ListCells(ctx context.Context) ([]*Cell, error)
}
