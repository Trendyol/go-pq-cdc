package change

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestListArg(t *testing.T) {
	got, err := ListArg([]any{"a", "b"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b"}, got)

	got, err = ListArg([]string{"a"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, got)

	for _, bad := range []any{"a", nil, []any{}, []any{1}, []any{""}} {
		_, err := ListArg(bad)
		require.Error(t, err, "%v", bad)
	}
}

func TestMapArg(t *testing.T) {
	want := map[string]any{"a": 1}
	for _, in := range []any{map[string]any{"a": 1}, map[any]any{"a": 1}} {
		got, err := MapArg(in)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	got, err := MapArg(map[string]string{"a": "b"})
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"a": "b"}, got)

	for _, bad := range []any{[]any{"a"}, map[any]any{1: "a"}, map[string]any{}, map[string]any{"": 1}} {
		_, err := MapArg(bad)
		require.Error(t, err, "%v", bad)
	}
}

func TestStringMapArg(t *testing.T) {
	got, err := StringMapArg(map[any]any{"id": "user_id"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"id": "user_id"}, got)

	for _, bad := range []any{map[any]any{"id": 1}, map[any]any{"id": ""}, "x"} {
		_, err := StringMapArg(bad)
		require.Error(t, err, "%v", bad)
	}
}

func TestStringArg(t *testing.T) {
	got, err := StringArg("users.v1")
	require.NoError(t, err)
	assert.Equal(t, "users.v1", got)

	for _, bad := range []any{"", nil, 1, []any{"a"}} {
		_, err := StringArg(bad)
		require.Error(t, err, "%v", bad)
	}
}

func TestBoolArg(t *testing.T) {
	got, err := BoolArg(true)
	require.NoError(t, err)
	assert.True(t, got)

	_, err = BoolArg("yes")
	require.Error(t, err)
}

func TestParseOp(t *testing.T) {
	op, err := ParseOp("snapshot")
	require.NoError(t, err)
	assert.Equal(t, Snapshot, op)

	_, err = ParseOp("UPSERT")
	assert.Error(t, err)
}
