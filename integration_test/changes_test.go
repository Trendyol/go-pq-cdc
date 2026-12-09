package integration

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The changes section of the config runs inside the connector: the listener
// sees changed rows, never sees dropped ones, and acks only what it got.
func TestChangesFromConfig(t *testing.T) {
	ctx := context.Background()

	cdcCfg := Config
	cdcCfg.Slot.Name = "slot_test_changes_from_config"
	cdcCfg.Changes = map[string][]config.ChangeStep{
		"books": {
			{"operations": []any{"INSERT", "UPDATE"}},
			{"rename": map[string]any{"name": "title"}},
			{"insertFields": map[string]any{"source": "it"}},
		},
	}

	postgresConn, err := newPostgresConn()
	require.NoError(t, err)
	require.NoError(t, SetupTestDB(ctx, postgresConn, cdcCfg))

	messageCh := make(chan any, 10)
	connector, err := cdc.NewConnector(ctx, cdcCfg, func(ctx *replication.ListenerContext) {
		switch msg := ctx.Message.(type) {
		case *format.Insert, *format.Delete, *format.Update:
			messageCh <- msg
		}
		_ = ctx.Ack()
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		connector.Close()
		assert.NoError(t, RestoreDB(ctx))
		assert.NoError(t, postgresConn.Close(ctx))
	})

	go connector.Start(ctx)
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	require.NoError(t, connector.WaitUntilReady(waitCtx))
	cancel()

	filteredBefore := fetchFilteredMetric()

	books := CreateBooks(2)
	for _, b := range books {
		require.NoError(t, pgExec(ctx, postgresConn, fmt.Sprintf("INSERT INTO books(id, name) VALUES(%d, '%s')", b.ID, b.Name)))
	}
	require.NoError(t, pgExec(ctx, postgresConn, "DELETE FROM books WHERE id = 1"))
	require.NoError(t, pgExec(ctx, postgresConn, "INSERT INTO books(id, name) VALUES(99, 'last')"))

	want := []map[string]any{
		{"id": int32(books[0].ID), "title": books[0].Name, "source": "it"},
		{"id": int32(books[1].ID), "title": books[1].Name, "source": "it"},
		{"id": int32(99), "title": "last", "source": "it"},
	}
	for i := range want {
		select {
		case m := <-messageCh:
			insert, ok := m.(*format.Insert)
			require.True(t, ok, "the delete must not reach the listener, got %T", m)
			assert.Equal(t, want[i], insert.Decoded)
		case <-time.After(5 * time.Second):
			t.Fatalf("message %d did not arrive", i)
		}
	}

	assert.Eventually(t, func() bool { return fetchFilteredMetric()-filteredBefore == 1 }, 3*time.Second, 50*time.Millisecond)
}

func fetchFilteredMetric() int {
	m, _ := fetchMetrics("go_pq_cdc_filtered_total")
	mi, _ := strconv.Atoi(m)
	return mi
}
