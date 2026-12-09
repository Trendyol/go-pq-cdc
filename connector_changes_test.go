package cdc

import (
	"testing"

	"github.com/Trendyol/go-pq-cdc/change"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSnapshotHandler_RunsChanges(t *testing.T) {
	var seen []*format.Snapshot
	c := &connector{
		listenerFunc: func(ctx *replication.ListenerContext) {
			seen = append(seen, ctx.Message.(*format.Snapshot))
		},
		changes: func(c *change.Change) bool {
			delete(c.New, "password")
			return c.New["id"] != 2
		},
	}

	row := func(id int) *format.Snapshot {
		return &format.Snapshot{EventType: format.SnapshotEventTypeData, Schema: "public", Table: "users", Data: map[string]any{"id": id, "password": "x"}}
	}
	require.NoError(t, c.snapshotHandler(&format.Snapshot{EventType: format.SnapshotEventTypeBegin}))
	require.NoError(t, c.snapshotHandler(row(1)))
	require.NoError(t, c.snapshotHandler(row(2)))

	require.Len(t, seen, 2, "the begin event and row 1; row 2 is dropped")
	assert.Equal(t, format.SnapshotEventTypeBegin, seen[0].EventType)
	assert.Equal(t, map[string]any{"id": 1}, seen[1].Data)
}

func TestSnapshotHandler_WithoutChanges(t *testing.T) {
	var seen int
	c := &connector{listenerFunc: func(*replication.ListenerContext) { seen++ }}
	require.NoError(t, c.snapshotHandler(&format.Snapshot{EventType: format.SnapshotEventTypeData}))
	assert.Equal(t, 1, seen)
}
