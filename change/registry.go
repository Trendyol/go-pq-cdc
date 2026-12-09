package change

import (
	"fmt"
	"slices"
	"sync"
)

// Factory builds a step from the arguments a config file gives it, such as
// [email] for {mask: [email]}. Arguments arrive as a YAML or JSON decoder
// produced them, so lists are []any and maps are map[any]any or map[string]any.
type Factory func(args any) (Step, error)

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
)

// Register makes a step usable by name in config files. Each built-in step
// registers itself from an init function in its own file, and so can a step
// written outside this module:
//
//	func init() { change.Register("hash", hashFromConfig) }
//
// Register panics if name is empty, f is nil or name is already registered.
func Register(name string, f Factory) {
	registryMu.Lock()
	defer registryMu.Unlock()
	if name == "" || f == nil {
		panic("change: Register needs a name and a factory")
	}
	if _, ok := registry[name]; ok {
		panic(fmt.Sprintf("change: step %q registered twice", name))
	}
	registry[name] = f
}

// Names returns the registered step names in order.
func Names() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// Build turns a step by name into a step, using the factory registered for name.
func Build(name string, args any) (Step, error) {
	registryMu.RLock()
	f, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("unknown step %q, known steps: %v", name, Names())
	}
	step, err := f(args)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", name, err)
	}
	return step, nil
}
