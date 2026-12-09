package change

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
)

// FromConfig builds one step from the changes section of the connector config:
// per table, its steps by name in the order written. Changes on tables without
// rules pass through. It reports every problem at once and returns a nil step
// when there are no rules.
//
//	changes:
//	  public.users:
//	    - operations: [INSERT, UPDATE]
//	    - exclude: [password]
//	    - mask: [email]
//	    - rename: {id: user_id}
func FromConfig(changes map[string][]config.ChangeStep) (Step, error) {
	if len(changes) == 0 {
		return nil, nil
	}

	var errs []error
	tables := make(map[string][]Step, len(changes))
	for _, name := range slices.Sorted(maps.Keys(changes)) {
		table := QualifiedName(name)
		if _, ok := tables[table]; ok {
			errs = append(errs, fmt.Errorf("changes: table %s is listed twice", table))
			continue
		}
		steps, stepErrs := buildSteps(changes[name])
		for _, err := range stepErrs {
			errs = append(errs, fmt.Errorf("changes: %s: %w", table, err))
		}
		tables[table] = steps
	}
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	return func(c *Change) bool {
		steps, ok := tables[c.FullName()]
		if !ok {
			return true
		}
		return Run(c, steps...)
	}, nil
}

func buildSteps(entries []config.ChangeStep) ([]Step, []error) {
	var errs []error
	steps := make([]Step, 0, len(entries))
	for i, entry := range entries {
		if len(entry) != 1 {
			errs = append(errs, fmt.Errorf("step %d must have exactly one name, got %d", i+1, len(entry)))
			continue
		}
		for name, args := range entry {
			step, err := Build(name, args)
			if err != nil {
				errs = append(errs, fmt.Errorf("step %d: %w", i+1, err))
				continue
			}
			steps = append(steps, step)
		}
	}
	return steps, errs
}

// ApplyTo runs step on a decoded message and writes the result back into it,
// so whoever receives the message sees the changed rows. It returns false when
// step drops the change. Messages that carry no row (relations, truncates,
// logical messages, snapshot begin and end events) are left alone and kept.
func ApplyTo(msg any, step Step) bool {
	c, ok := FromMessage(msg)
	if !ok {
		return true
	}
	if !step(c) {
		return false
	}
	switch m := msg.(type) {
	case *format.Insert:
		m.Decoded = c.New
	case *format.Update:
		m.OldDecoded, m.NewDecoded = c.Old, c.New
	case *format.Delete:
		m.OldDecoded = c.Old
	case *format.Snapshot:
		m.Data = c.New
	}
	return true
}

// QualifiedName returns a table name as schema.table, reading a name without a schema as public.table.
func QualifiedName(name string) string {
	if strings.Contains(name, ".") {
		return name
	}
	return defaultSchema + "." + name
}
