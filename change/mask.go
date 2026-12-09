package change

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("mask", func(args any) (Step, error) {
		cols, err := ListArg(args)
		if err != nil {
			return nil, err
		}
		return Mask(cols...), nil
	})
}

// MaskValue is what Mask writes in place of a column's value.
const MaskValue = "***"

// Mask replaces the values of the given columns with MaskValue in both rows,
// so consumers see that the column exists without seeing its value. NULL values stay NULL.
//
// In a config file: {mask: [email]}.
func Mask(cols ...string) Step {
	return func(c *Change) bool {
		for _, row := range []map[string]any{c.Old, c.New} {
			for _, col := range cols {
				if v, ok := row[col]; ok && v != nil {
					row[col] = MaskValue
				}
			}
		}
		return true
	}
}
