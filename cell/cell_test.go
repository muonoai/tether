package cell_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/muonoai/tether/cell"
)

func TestCheckName(t *testing.T) {
	for _, ok := range []string{"a", "east", "cell1", strings.Repeat("z", 16)} {
		assert.NoError(t, cell.CheckName(ok), ok)
	}

	for _, bad := range []string{"", "East", "cell-1", "cell_1", "cell 1", strings.Repeat("z", 17)} {
		assert.Error(t, cell.CheckName(bad), bad)
	}
}

func TestValidate(t *testing.T) {
	var none *cell.Cell
	require.Error(t, none.Validate())

	require.NoError(t, (&cell.Cell{Name: "east", ServerReference: "east.example.com:8883 east2.example.com:8883", Address: "[::1]:8883"}).Validate(),
		"a reference may list several servers, separated by spaces")
	require.Error(t, (&cell.Cell{Name: "East"}).Validate())
	require.Error(t, (&cell.Cell{Name: "east", ServerReference: "a\tb"}).Validate())
	require.Error(t, (&cell.Cell{Name: "east", Address: "a b"}).Validate())
	require.Error(t, (&cell.Cell{Name: "east", Address: "a\x7f"}).Validate())
}
