package metrics

import "strings"

// Filter is the WHERE clause of a query. All of its conditions have to hold, and each is in
// parentheses: without them, an OR in one condition lets in what another one keeps out.
type Filter struct {
	conditions []string
	params     []any
}

// Require adds a condition, with a value for each of its question marks.
func (f *Filter) Require(condition string, params ...any) {
	f.conditions = append(f.conditions, "("+condition+")")
	f.params = append(f.params, params...)
}

// SQL is empty if nothing is required.
func (f *Filter) SQL() string {
	if len(f.conditions) == 0 {
		return ""
	}

	return "WHERE " + strings.Join(f.conditions, " AND ")
}

// Params has the values for SQL, in the same order.
func (f *Filter) Params() []any {
	return f.params
}
