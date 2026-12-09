package change

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("rename", func(args any) (Step, error) {
		names, err := StringMapArg(args)
		if err != nil {
			return nil, err
		}
		return Rename(names), nil
	})
}

// Rename renames columns in both rows, from the key of names to its value.
//
// In a config file: {rename: {user_id: customer_id}}.
func Rename(names map[string]string) Step {
	return func(c *Change) bool {
		c.Old = renameColumns(c.Old, names)
		c.New = renameColumns(c.New, names)
		return true
	}
}

// renameColumns builds a new map so a rename onto an existing name cannot be undone
// by a later rename in the same pass.
func renameColumns(row map[string]any, names map[string]string) map[string]any {
	if row == nil {
		return nil
	}
	renamed := make(map[string]any, len(row))
	for col, v := range row {
		if to, ok := names[col]; ok {
			col = to
		}
		renamed[col] = v
	}
	return renamed
}
