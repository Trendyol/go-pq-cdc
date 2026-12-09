package change

import (
	"maps"
	"slices"
)

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("insertFields", func(args any) (Step, error) {
		fields, err := MapArg(args)
		if err != nil {
			return nil, err
		}
		steps := make([]Step, 0, len(fields))
		for _, col := range slices.Sorted(maps.Keys(fields)) {
			steps = append(steps, InsertField(col, fields[col]))
		}
		return func(c *Change) bool { return Run(c, steps...) }, nil
	})
}

// InsertField sets col to value in every row the change carries, overwriting an existing column.
//
// In a config file: {insertFields: {source_db: users-db}}.
func InsertField(col string, value any) Step {
	return func(c *Change) bool {
		for _, row := range []map[string]any{c.Old, c.New} {
			if row != nil {
				row[col] = value
			}
		}
		return true
	}
}
