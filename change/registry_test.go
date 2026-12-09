package change

import (
	"errors"
	"strings"
	"testing"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNames_ListsBuiltInSteps(t *testing.T) {
	names := Names()
	for _, want := range []string{"exclude", "include", "insertFields", "mask", "operations", "rename"} {
		assert.Contains(t, names, want)
	}
	assert.IsIncreasing(t, names)
}

// A step written outside the package becomes usable by name in config files
// with one Register call, without touching any other step.
func TestRegister_NewStepIsUsableFromConfig(t *testing.T) {
	Register("test-upper", func(args any) (Step, error) {
		cols, err := ListArg(args)
		if err != nil {
			return nil, err
		}
		return func(c *Change) bool {
			for _, col := range cols {
				if s, ok := c.New[col].(string); ok {
					c.New[col] = strings.ToUpper(s)
				}
			}
			return true
		}, nil
	})
	t.Cleanup(func() { unregister("test-upper") })

	step, err := FromConfig(map[string][]config.ChangeStep{
		"users": {{"test-upper": []any{"name"}}},
	})
	require.NoError(t, err)

	c := &Change{Op: Insert, Schema: "public", Table: "users", New: map[string]any{"name": "ada"}}
	require.True(t, step(c))
	assert.Equal(t, "ADA", c.New["name"])
}

func TestRegister_Panics(t *testing.T) {
	noop := func(any) (Step, error) { return nil, nil }
	assert.Panics(t, func() { Register("", noop) }, "empty name")
	assert.Panics(t, func() { Register("x", nil) }, "nil factory")
	assert.Panics(t, func() { Register("mask", noop) }, "registered twice")
}

func TestBuild(t *testing.T) {
	step, err := Build("exclude", []any{"password"})
	require.NoError(t, err)
	c := &Change{New: map[string]any{"id": 1, "password": "x"}}
	require.True(t, step(c))
	assert.Equal(t, map[string]any{"id": 1}, c.New)

	for _, name := range Names() {
		_, err := Build(name, "not a list or map")
		require.Error(t, err, name)
	}

	_, err = Build("nope", nil)
	require.ErrorContains(t, err, `unknown step "nope"`)

	Register("test-fails", func(any) (Step, error) { return nil, errors.New("boom") })
	t.Cleanup(func() { unregister("test-fails") })
	_, err = Build("test-fails", nil)
	assert.EqualError(t, err, "test-fails: boom")
}

func unregister(name string) {
	registryMu.Lock()
	defer registryMu.Unlock()
	delete(registry, name)
}
