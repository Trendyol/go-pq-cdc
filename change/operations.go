package change

import (
	"fmt"
	"strings"
)

func init() { //nolint:gochecknoinits // each step registers itself by name; see Register
	Register("operations", func(args any) (Step, error) {
		names, err := ListArg(args)
		if err != nil {
			return nil, err
		}
		ops := make([]Op, len(names))
		for i, name := range names {
			op, err := ParseOp(name)
			if err != nil {
				return nil, err
			}
			ops[i] = op
		}
		return OnlyOps(ops...), nil
	})
}

// ParseOp reads an operation name case-insensitively.
func ParseOp(name string) (Op, error) {
	op := Op(strings.ToUpper(name))
	switch op {
	case Insert, Update, Delete, Snapshot:
		return op, nil
	default:
		return "", fmt.Errorf("unknown operation %q", name)
	}
}

// OnlyOps keeps changes whose operation is one of ops.
//
// In a config file: {operations: [INSERT, UPDATE]}.
func OnlyOps(ops ...Op) Step {
	return Step(IsOp(ops...))
}
