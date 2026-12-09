package config

import (
	"errors"
	"fmt"
)

// ChangeStep is one entry of a table's change rules: a step name and its
// arguments, such as {mask: [email]}. The change package turns the name into
// a step through its registry, so this package needs to know no step.
type ChangeStep map[string]any

// validateChanges checks the shape of every entry; the step names and their
// arguments are checked when the change package builds the steps.
func validateChanges(changes map[string][]ChangeStep) error {
	var err error
	for table, steps := range changes {
		if table == "" {
			err = errors.Join(err, errors.New("changes: table name cannot be empty"))
		}
		for i, step := range steps {
			if len(step) != 1 {
				err = errors.Join(err, fmt.Errorf("changes: %s step %d must have exactly one name, got %d", table, i+1, len(step)))
			}
		}
	}
	return err
}
