package change

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("include", func(args any) (Step, error) {
		cols, err := ListArg(args)
		if err != nil {
			return nil, err
		}
		return Include(cols...), nil
	})
}

// Include keeps only the given columns in both the old and the new row.
//
// In a config file: {include: [id, name]}.
func Include(cols ...string) Step {
	keep := toSet(cols)
	return func(c *Change) bool {
		for _, row := range []map[string]any{c.Old, c.New} {
			for col := range row {
				if _, ok := keep[col]; !ok {
					delete(row, col)
				}
			}
		}
		return true
	}
}
