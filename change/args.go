package change

import "fmt"

// Helpers for factories: they read step arguments as a YAML or JSON decoder
// produced them, so a step written outside this package can use them too.

// ListArg reads a non-empty list of non-empty strings, such as [id, name].
func ListArg(args any) ([]string, error) {
	var items []any
	switch v := args.(type) {
	case []string:
		return v, nil
	case []any:
		items = v
	default:
		return nil, fmt.Errorf("want a list, got %v", args)
	}
	if len(items) == 0 {
		return nil, fmt.Errorf("want at least one value")
	}
	out := make([]string, len(items))
	for i, item := range items {
		s, ok := item.(string)
		if !ok || s == "" {
			return nil, fmt.Errorf("want non-empty names, got %v", item)
		}
		out[i] = s
	}
	return out, nil
}

// MapArg reads a non-empty map with non-empty string keys, such as {source_db: users-db}.
func MapArg(args any) (map[string]any, error) {
	var out map[string]any
	switch v := args.(type) {
	case map[string]any:
		out = v
	case map[string]string:
		out = make(map[string]any, len(v))
		for k, val := range v {
			out[k] = val
		}
	case map[any]any:
		out = make(map[string]any, len(v))
		for k, val := range v {
			key, ok := k.(string)
			if !ok {
				return nil, fmt.Errorf("want column names as keys, got %v", k)
			}
			out[key] = val
		}
	default:
		return nil, fmt.Errorf("want a map, got %v", args)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("want at least one entry")
	}
	for k := range out {
		if k == "" {
			return nil, fmt.Errorf("want non-empty column names")
		}
	}
	return out, nil
}

// StringMapArg reads a MapArg whose values are non-empty strings, such as {id: user_id}.
func StringMapArg(args any) (map[string]string, error) {
	m, err := MapArg(args)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		s, ok := v.(string)
		if !ok || s == "" {
			return nil, fmt.Errorf("%s: want a non-empty name, got %v", k, v)
		}
		out[k] = s
	}
	return out, nil
}

// StringArg reads a non-empty string, such as users.v1.
func StringArg(args any) (string, error) {
	s, ok := args.(string)
	if !ok || s == "" {
		return "", fmt.Errorf("want a non-empty string, got %v", args)
	}
	return s, nil
}

// BoolArg reads true or false.
func BoolArg(args any) (bool, error) {
	b, ok := args.(bool)
	if !ok {
		return false, fmt.Errorf("want true or false, got %v", args)
	}
	return b, nil
}

func toSet(values []string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, v := range values {
		set[v] = struct{}{}
	}
	return set
}
