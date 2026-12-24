package torznab_test

import (
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/torznab"
	"github.com/stretchr/testify/assert"
)

// TestChooseCategories has the same cases as `choose_categories` in the Rust service.
func TestChooseCategories(t *testing.T) {
	everything := torznab.CategoryChoice{Everything: true}
	these := func(ids ...int) torznab.CategoryChoice { return torznab.CategoryChoice{IDs: ids} }

	for _, test := range []struct {
		requested []int
		want      torznab.CategoryChoice
	}{
		{nil, everything},
		{[]int{2000}, these(2000)},
		{[]int{2000, 7000}, these(2000, 7000)},
		{[]int{8000}, these(8000)},
		// Others next to one that is offered change nothing.
		{[]int{2040, 2070}, these(2040)},
		{[]int{1000, 2000, 5070}, these(2000)},
		// Only others: the main category, once.
		{[]int{5070}, these(5000)},
		{[]int{5070, 5080, 2010}, these(5000, 2000)},
		{[]int{1000, 5070}, these(5000)},
		{[]int{8010}, these(8000)},
		// No main category either.
		{[]int{1000}, these()},
		{[]int{0}, these()},
		{[]int{-1}, these()},
		{[]int{-2000}, these()},
		{[]int{9000, 100000, 102000}, these()},
	} {
		assert.Equal(t, test.want, torznab.ChooseCategories(test.requested), "%v", test.requested)
	}
}
