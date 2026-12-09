package change

import (
	"encoding/json"
	"testing"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"
)

const changesYAML = `
changes:
  users:
    - operations: [insert, UPDATE]
    - exclude: [password]
    - rename: {id: user_id}
    - mask: [user_id]
    - insertFields: {source_db: users-db, version: 2}
  sales.orders:
    - include: [id, status]
`

func yamlChanges(t *testing.T, doc string) map[string][]config.ChangeStep {
	t.Helper()
	var cfg config.Config
	require.NoError(t, yaml.Unmarshal([]byte(doc), &cfg))
	return cfg.Changes
}

func TestFromConfig_RunsStepsInTheOrderWritten(t *testing.T) {
	step, err := FromConfig(yamlChanges(t, changesYAML))
	require.NoError(t, err)

	c := &Change{
		Op: Update, Schema: "public", Table: "users",
		Old: map[string]any{"id": 1, "name": "old", "password": "x"},
		New: map[string]any{"id": 1, "name": "new", "password": "x"},
	}
	require.True(t, step(c))

	// rename runs before mask, so the renamed column is the one masked.
	want := func(name string) map[string]any {
		return map[string]any{"user_id": MaskValue, "name": name, "source_db": "users-db", "version": 2}
	}
	assert.Equal(t, want("old"), c.Old)
	assert.Equal(t, want("new"), c.New)
}

func TestFromConfig_PerTable(t *testing.T) {
	step, err := FromConfig(yamlChanges(t, changesYAML))
	require.NoError(t, err)

	t.Run("filters", func(t *testing.T) {
		assert.False(t, step(&Change{Op: Delete, Schema: "public", Table: "users"}))
	})
	t.Run("other schema", func(t *testing.T) {
		c := &Change{Op: Delete, Schema: "sales", Table: "orders", Old: map[string]any{"id": 1, "status": "paid", "note": "x"}}
		require.True(t, step(c))
		assert.Equal(t, map[string]any{"id": 1, "status": "paid"}, c.Old)
	})
	t.Run("table without rules passes untouched", func(t *testing.T) {
		c := &Change{Op: Delete, Schema: "public", Table: "audit", Old: map[string]any{"password": "x"}}
		require.True(t, step(c))
		assert.Equal(t, map[string]any{"password": "x"}, c.Old)
	})
}

func TestFromConfig_JSON(t *testing.T) {
	var cfg config.Config
	require.NoError(t, json.Unmarshal([]byte(`{"changes": {"users": [
		{"rename": {"id": "user_id"}},
		{"insertFields": {"source_db": "users-db"}},
		{"exclude": ["password"]}
	]}}`), &cfg))

	step, err := FromConfig(cfg.Changes)
	require.NoError(t, err)

	c := &Change{Op: Insert, Schema: "public", Table: "users", New: map[string]any{"id": 1, "password": "x"}}
	require.True(t, step(c))
	assert.Equal(t, map[string]any{"user_id": 1, "source_db": "users-db"}, c.New)
}

func TestFromConfig_Empty(t *testing.T) {
	step, err := FromConfig(nil)
	require.NoError(t, err)
	assert.Nil(t, step)
}

func TestFromConfig_ReportsEveryProblem(t *testing.T) {
	_, err := FromConfig(yamlChanges(t, `
changes:
  public.users:
    - mak: [email]
    - mask: email
    - operations: [UPSERT]
    - rename: {id: ""}
    - {exclude: [a], mask: [b]}
  users:
    - mask: [email]
  orders:
    - include: []
    - insertFields: {}
`))
	require.Error(t, err)
	for _, want := range []string{
		`step 1: unknown step "mak"`,
		"step 2: mask: want a list",
		`step 3: operations: unknown operation "UPSERT"`,
		"step 4: rename: id: want a non-empty name",
		"step 5 must have exactly one name, got 2",
		"public.orders: step 1: include: want at least one value",
		"step 2: insertFields: want at least one entry",
	} {
		assert.Contains(t, err.Error(), want)
	}
	// users and public.users are the same table; tables are read in name order.
	assert.Contains(t, err.Error(), "table public.users is listed twice")
}

func TestApplyTo_WritesBack(t *testing.T) {
	step := Run2(Exclude("password"), Rename(map[string]string{"id": "user_id"}))

	t.Run("insert", func(t *testing.T) {
		m := &format.Insert{TableNamespace: "public", TableName: "users", Decoded: map[string]any{"id": 1, "password": "x"}}
		require.True(t, ApplyTo(m, step))
		assert.Equal(t, map[string]any{"user_id": 1}, m.Decoded)
	})
	t.Run("update", func(t *testing.T) {
		m := &format.Update{
			TableNamespace: "public", TableName: "users",
			OldDecoded: map[string]any{"id": 1, "password": "x"},
			NewDecoded: map[string]any{"id": 1, "password": "y"},
		}
		require.True(t, ApplyTo(m, step))
		assert.Equal(t, map[string]any{"user_id": 1}, m.OldDecoded)
		assert.Equal(t, map[string]any{"user_id": 1}, m.NewDecoded)
	})
	t.Run("delete", func(t *testing.T) {
		m := &format.Delete{TableNamespace: "public", TableName: "users", OldDecoded: map[string]any{"id": 1, "password": "x"}}
		require.True(t, ApplyTo(m, step))
		assert.Equal(t, map[string]any{"user_id": 1}, m.OldDecoded)
	})
	t.Run("snapshot", func(t *testing.T) {
		m := &format.Snapshot{EventType: format.SnapshotEventTypeData, Schema: "public", Table: "users", Data: map[string]any{"id": 1, "password": "x"}}
		require.True(t, ApplyTo(m, step))
		assert.Equal(t, map[string]any{"user_id": 1}, m.Data)
	})
}

func TestApplyTo_Drop(t *testing.T) {
	assert.False(t, ApplyTo(&format.Delete{}, OnlyOps(Insert)))
}

func TestApplyTo_KeepsMessagesWithoutRows(t *testing.T) {
	drop := func(*Change) bool { return false }
	assert.True(t, ApplyTo(&format.Relation{}, drop))
	assert.True(t, ApplyTo(&format.Snapshot{EventType: format.SnapshotEventTypeBegin}, drop))
}

// Run2 chains steps into one, as FromConfig hands the connector a single step.
func Run2(steps ...Step) Step {
	return func(c *Change) bool { return Run(c, steps...) }
}

func TestQualifiedName(t *testing.T) {
	assert.Equal(t, "public.users", QualifiedName("users"))
	assert.Equal(t, "sales.orders", QualifiedName("sales.orders"))
}
