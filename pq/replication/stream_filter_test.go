package replication

import (
	"context"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/internal/metric"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dropDeletes is a filter that drops every delete and keeps everything else.
func dropDeletes(msg any) bool {
	_, isDelete := msg.(*format.Delete)
	return !isDelete
}

func deleteRow(walStart int64) *Message {
	return &Message{message: &format.Delete{TableName: "books"}, walStart: walStart}
}

// runFilterStream runs processLoop over msgs with filter, the way
// runHeartbeatStream does, and returns the messages the listener saw.
func runFilterStream(t *testing.T, filter MessageFilter, listener ListenerFunc, msgs ...*Message) (*stream, *messageBuffer) {
	t.Helper()
	s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), listener, WithMessageFilter(filter)).(*stream)
	buf := &messageBuffer{outCh: s.messageCH}
	for _, m := range msgs {
		require.True(t, buf.send(m))
	}
	close(s.messageCH)
	require.NoError(t, s.processLoop(context.Background()))
	return s, buf
}

func TestFilter_DroppedMessageIsNotDelivered(t *testing.T) {
	var seen []any
	s, buf := runFilterStream(t, dropDeletes, func(l *ListenerContext) {
		seen = append(seen, l.Message)
		_ = l.Ack()
	}, bookRow(100), deleteRow(150), bookRow(200))

	require.Len(t, seen, 2)
	assert.Equal(t, pq.LSN(100), seen[0].(*format.Insert).LSN)
	assert.Equal(t, pq.LSN(200), seen[1].(*format.Insert).LSN)
	assert.Equal(t, buf.sent, s.acked.Load(), "the dropped delete counts as acked")
	assert.Equal(t, pq.LSN(200), s.LoadConfirmedXLogPos())
}

// With nothing in flight, a dropped message confirms its own position, so a
// table whose changes are all filtered out still lets the slot advance.
func TestFilter_DroppedMessageConfirmsWhenNothingIsInFlight(t *testing.T) {
	t.Run("nothing delivered", func(t *testing.T) {
		s, buf := runFilterStream(t, dropDeletes, nil, deleteRow(150))
		assert.Equal(t, pq.LSN(150), s.LoadConfirmedXLogPos())
		assert.Equal(t, buf.sent, s.acked.Load())
	})
	t.Run("everything delivered acked", func(t *testing.T) {
		s, _ := runFilterStream(t, dropDeletes, func(l *ListenerContext) { _ = l.Ack() }, bookRow(100), deleteRow(150))
		assert.Equal(t, pq.LSN(150), s.LoadConfirmedXLogPos())
	})
}

// The case a plain Ack on a dropped message gets wrong: a batching listener
// still holds an earlier row. Confirming the dropped message would make the
// server skip that row if the process died before the flush.
func TestFilter_DoesNotConfirmPastUnackedMessage(t *testing.T) {
	held := make(chan *ListenerContext, 1)
	h := newKeepaliveHarness(t, func(l *ListenerContext) { held <- l })
	h.s.filter = dropDeletes
	h.startProcess()

	h.dispatch(&format.Begin{Xid: 5, FinalLSN: 110}, 10)
	h.dispatch(&format.Insert{XID: 5, TableName: "books"}, 20)
	h.dispatch(&format.Commit{CommitLSN: 110, TransactionEndLSN: 120}, 110)
	row := receiveListener(t, held) // delivered at 120, held un-acked

	h.dispatch(&format.Begin{Xid: 6, FinalLSN: 190}, 130)
	h.dispatch(&format.Delete{XID: 6, TableName: "books"}, 180)
	h.dispatch(&format.Commit{CommitLSN: 190, TransactionEndLSN: 200}, 190)
	require.Eventually(t, func() bool { return h.s.acked.Load() == 1 }, 2*time.Second, time.Millisecond,
		"the dropped delete was not settled")
	assert.Zero(t, h.s.LoadConfirmedXLogPos(), "the dropped delete must not confirm past the un-acked row")
	assert.Zero(t, h.keepalive(300), "the row is still in flight")

	require.NoError(t, row.Ack())
	assert.Equal(t, pq.LSN(120), h.s.LoadConfirmedXLogPos())
	assert.Equal(t, h.buf.sent, h.s.acked.Load(), "the dropped delete counts as acked")
	assert.Equal(t, pq.LSN(300), h.keepalive(300), "idle: the keepalive confirms the WAL end")
}

// A plain filter that never drops would leave the idle-slot confirm alone; one
// that drops without settling the ack would stall it for good. This is the
// second case done right: sent and acked stay equal.
func TestFilter_DroppedMessageDoesNotStallIdleConfirm(t *testing.T) {
	h := newKeepaliveHarness(t, func(l *ListenerContext) { _ = l.Ack() })
	h.s.filter = dropDeletes
	h.startProcess()

	h.dispatch(&format.Begin{Xid: 6, FinalLSN: 190}, 130)
	h.dispatch(&format.Delete{XID: 6, TableName: "books"}, 180)
	h.dispatch(&format.Commit{CommitLSN: 190, TransactionEndLSN: 200}, 190)
	require.Eventually(t, func() bool { return h.s.acked.Load() == h.buf.sent }, 2*time.Second, time.Millisecond)

	assert.Equal(t, pq.LSN(500), h.keepalive(500))
}

func TestFilter_ChangesTheDeliveredMessage(t *testing.T) {
	var seen *format.Insert
	runFilterStream(t, func(msg any) bool {
		if ins, ok := msg.(*format.Insert); ok {
			delete(ins.Decoded, "password")
		}
		return true
	}, func(l *ListenerContext) {
		seen = l.Message.(*format.Insert)
	}, &Message{message: &format.Insert{TableName: "users", Decoded: map[string]any{"id": 1, "password": "x"}}, walStart: 100})

	require.NotNil(t, seen)
	assert.Equal(t, map[string]any{"id": 1}, seen.Decoded)
}

func TestFilter_SeesEveryMessageButHeartbeats(t *testing.T) {
	var filtered []any
	s := NewStream("", heartbeatConfig(), metric.NewMetric("test_slot"), func(*ListenerContext) {},
		WithMessageFilter(func(msg any) bool {
			filtered = append(filtered, msg)
			return true
		})).(*stream)
	buf := &messageBuffer{outCh: s.messageCH}
	require.True(t, buf.send(heartbeatRow()))
	require.True(t, buf.send(bookRow(100)))
	close(s.messageCH)
	require.NoError(t, s.processLoop(context.Background()))

	require.Len(t, filtered, 1, "the heartbeat is settled before the filter")
	assert.IsType(t, &format.Insert{}, filtered[0])
}
