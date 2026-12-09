package change

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("exclude", func(args any) (Step, error) {
		cols, err := ListArg(args)
		if err != nil {
			return nil, err
		}
		return Exclude(cols...), nil
	})
}

// Exclude removes the given columns from both the old and the new row.
//
// In a config file: {exclude: [password]}.
func Exclude(cols ...string) Step {
	return func(c *Change) bool {
		for _, col := range cols {
			delete(c.Old, col)
			delete(c.New, col)
		}
		return true
	}
}
