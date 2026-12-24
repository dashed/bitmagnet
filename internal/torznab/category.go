package torznab

import "slices"

type Category struct {
	ID     int           `xml:"id,attr"`
	Name   string        `xml:"name,attr"`
	Subcat []Subcategory `xml:"subcat"`
}

type Subcategory struct {
	ID   int    `xml:"id,attr"`
	Name string `xml:"name,attr"`
}

// Has returns true if the category has the given id or if any of its subcategories have the given id.
func (c Category) Has(id int) bool {
	if c.ID == id {
		return true
	}

	for _, sub := range c.Subcat {
		if sub.ID == id {
			return true
		}
	}

	return false
}

// CategoryChoice is what the categories of a request ask for: everything, a torrent in one of IDs, or
// nothing if there are none.
type CategoryChoice struct {
	Everything bool
	IDs        []int
}

// ChooseCategories decides which categories a request is about. It is the only place that does.
//
//  1. Categories that the server offers: those. Others next to them change nothing.
//  2. Only others, and some lie under a main category that it offers: these main categories. So 5070,
//     anime, finds what 5000, TV, finds.
//  3. Only others, and no main category for them: nothing. Everything would be the wrong answer to a
//     client that asks for games of a console.
//  4. No category at all: everything.
func ChooseCategories(requested []int) CategoryChoice {
	if len(requested) == 0 {
		return CategoryChoice{Everything: true}
	}

	var offered, main []int

	for _, id := range requested {
		if slices.ContainsFunc(TopLevelCategories, func(c Category) bool { return c.Has(id) }) {
			offered = append(offered, id)
		}

		above := id / 1000 * 1000
		if slices.ContainsFunc(TopLevelCategories, func(c Category) bool { return c.ID == above }) &&
			!slices.Contains(main, above) {
			main = append(main, above)
		}
	}

	if len(offered) > 0 {
		return CategoryChoice{IDs: offered}
	}

	return CategoryChoice{IDs: main}
}
