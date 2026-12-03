package replication

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/internal/metric"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- readMessage -----------------------------------------------------------

// capturedReadConn records what the read context looked like from inside
// ReceiveMessage and then fails, so a test can inspect how the sink bounded it.
// The state has to be sampled during the read: readMessage cancels its own
// deadline context before returning.
type capturedReadConn struct {
	calls       int
	readErr     error
	hasDeadline bool
	deadline    time.Time
}

func (c *capturedReadConn) Connect(context.Context) error                          { return nil }
func (c *capturedReadConn) IsClosed() bool                                         { return false }
func (c *capturedReadConn) Close(context.Context) error                            { return nil }
func (c *capturedReadConn) Frontend() *pgproto3.Frontend                           { return nil }
func (c *capturedReadConn) Exec(context.Context, string) *pgconn.MultiResultReader { return nil }

func (c *capturedReadConn) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	c.calls++
	c.readErr = ctx.Err()
	c.deadline, c.hasDeadline = ctx.Deadline()
	return nil, io.EOF
}

// The read deadline bounds one poll, so it must not be inherited from the run
// context: an already-expired run context still has to leave a live read
// context, otherwise the sink would see a read error before Close runs.
func TestReadMessageDetachesDeadlineFromRunContext(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	c := &capturedReadConn{}
	s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
	s.conn = c

	runCtx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	t.Cleanup(cancel)
	require.Error(t, runCtx.Err())

	_, err := s.readMessage(runCtx)
	require.Error(t, err)
	require.Equal(t, 1, c.calls)

	assert.NoError(t, c.readErr, "an expired run context must not already cancel the read")
	require.True(t, c.hasDeadline, "the read must be bounded")
	assert.WithinDuration(t, time.Now().Add(sinkReadTimeout), c.deadline, 500*time.Millisecond,
		"the read deadline must come from sinkReadTimeout, not from the run context")
}

// --- handleReadError -------------------------------------------------------

func TestHandleReadErrorClassifiesFailedReads(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	tests := []struct {
		name   string
		err    error
		closed bool
		want   sinkStep
	}{
		{name: "closed stream stops cleanly", err: io.ErrUnexpectedEOF, closed: true, want: sinkStop},
		{name: "terminated connection", err: io.EOF, want: sinkCorrupted},
		{name: "admin shutdown", err: &pgconn.PgError{Code: postgresAdminShutdown}, want: sinkCorrupted},
		{name: "unexpected protocol error", err: errors.New("boom"), want: sinkCorrupted},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
			s.closed.Store(tt.closed)

			assert.Equal(t, tt.want, s.handleReadError(t.Context(), tt.err))
		})
	}
}

// --- acknowledgeIdleStream -------------------------------------------------

func TestAcknowledgeIdleStreamReportsOnlyAKnownPosition(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	s, c := newStatusStream(time.Second)
	s.lastXLogPos = 0

	assert.Equal(t, sinkNext, s.acknowledgeIdleStream(t.Context()))
	assert.Zero(t, c.writeCount(), "nothing has been received, so there is nothing to acknowledge")

	s.lastXLogPos = 100

	assert.Equal(t, sinkNext, s.acknowledgeIdleStream(t.Context()))
	assert.Equal(t, 1, c.writeCount(), "an idle read still has to answer the walsender")
}

func TestAcknowledgeIdleStreamFailsOnWriteError(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	s, c := newStatusStream(time.Second)
	c.setWriteErr(errors.New("write failed"))

	assert.Equal(t, sinkCorrupted, s.acknowledgeIdleStream(t.Context()))
}

// --- extractPayload --------------------------------------------------------

func TestExtractPayload(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	tests := []struct {
		name   string
		msg    pgproto3.BackendMessage
		skip   bool
		wanted []byte
	}{
		{name: "copy data passes through", msg: &pgproto3.CopyData{Data: []byte{message.XLogDataByteID, 'b'}}, wanted: []byte{message.XLogDataByteID, 'b'}},
		{name: "server error is skipped", msg: &pgproto3.ErrorResponse{Code: "58P01", Message: "missing wal"}, skip: true},
		{name: "unexpected message is skipped", msg: &pgproto3.ReadyForQuery{TxStatus: 'I'}, skip: true},
		{name: "empty copy data is skipped", msg: &pgproto3.CopyData{}, skip: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			payload, ok := extractPayload(tt.msg)

			require.Equal(t, !tt.skip, ok)
			assert.Equal(t, tt.wanted, payload)
		})
	}
}

// --- handlePayload ---------------------------------------------------------

// xLogDataBody is a minimal WAL data body: WAL start, server WAL end, server
// time, then one unsupported logical message byte.
func xLogDataBody(walStart, walEnd pq.LSN) []byte {
	body := make([]byte, 25)
	binary.BigEndian.PutUint64(body[0:], uint64(walStart))
	binary.BigEndian.PutUint64(body[8:], uint64(walEnd))
	body[24] = 'Z'
	return body
}

func TestHandlePayloadRoutesByTypeByte(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))

	t.Run("keepalive", func(t *testing.T) {
		s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
		payload := append([]byte{message.PrimaryKeepaliveMessageByteID}, keepaliveData(500, false)...)

		assert.Equal(t, sinkNext, s.handlePayload(t.Context(), payload,
			&messageBuffer{outCh: s.messageCH}, &streamTxBuffer{}))
		assert.Equal(t, pq.LSN(500), s.LoadXLogPos())
	})

	t.Run("xlog data", func(t *testing.T) {
		s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)
		payload := append([]byte{message.XLogDataByteID}, xLogDataBody(400, 500)...)

		assert.Equal(t, sinkNext, s.handlePayload(t.Context(), payload,
			&messageBuffer{outCh: s.messageCH}, &streamTxBuffer{}))
		assert.Equal(t, pq.LSN(500), s.LoadXLogPos())
	})

	t.Run("unknown type byte is ignored", func(t *testing.T) {
		s := NewStream("", config.Config{}, metric.NewMetric("test_slot"), func(*ListenerContext) {}).(*stream)

		assert.Equal(t, sinkNext, s.handlePayload(t.Context(), []byte{'Z'},
			&messageBuffer{outCh: s.messageCH}, &streamTxBuffer{}))
		assert.Zero(t, s.LoadXLogPos())
	})

	t.Run("keepalive that cannot reply corrupts the stream", func(t *testing.T) {
		s, c := newStatusStream(time.Second)
		c.setWriteErr(errors.New("write failed"))
		payload := append([]byte{message.PrimaryKeepaliveMessageByteID}, keepaliveData(500, true)...)

		assert.Equal(t, sinkCorrupted, s.handlePayload(t.Context(), payload,
			&messageBuffer{outCh: s.messageCH}, &streamTxBuffer{}))
	})
}
