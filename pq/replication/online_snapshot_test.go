package replication

import (
	"bytes"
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
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/snapshot"
	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/stretchr/testify/require"
)

type blockedOnlineStartup struct {
	pq.Connection
	frontend *pgproto3.Frontend
	reading  chan struct{}
}

func (c *blockedOnlineStartup) IsClosed() bool               { return false }
func (c *blockedOnlineStartup) Close(context.Context) error  { return nil }
func (c *blockedOnlineStartup) Frontend() *pgproto3.Frontend { return c.frontend }
func (c *blockedOnlineStartup) ReceiveMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	close(c.reading)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestOnlineCloseCancelsReplicationStartup(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	cfg := config.Config{}
	cfg.SetDefault()
	s := NewOnlineStream("", cfg, metric.NewMetric("online_test"), nil).(*streamOnline)
	conn := &blockedOnlineStartup{
		frontend: pgproto3.NewFrontend(bytes.NewReader(nil), io.Discard),
		reading:  make(chan struct{}),
	}
	s.conn = conn

	startCtx, cancelStart := context.WithCancel(t.Context())
	defer cancelStart()
	started := make(chan error, 1)
	go func() { started <- s.Open(startCtx) }()
	select {
	case <-conn.reading:
	case <-time.After(2 * time.Second):
		t.Fatal("online startup never waited for copy both")
	}

	closeCtx, cancelClose := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancelClose()
	stopped := make(chan error, 1)
	go func() { stopped <- s.Close(closeCtx) }()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-closeCtx.Done():
		t.Fatal("close did not cancel online replication startup")
	}
	if err := <-started; !errors.Is(err, context.Canceled) {
		t.Fatalf("open returned %v, want cancellation", err)
	}
}

func TestOnlineHandlePayloadSkipsTypeButNotMalformedWAL(t *testing.T) {
	p := onlineProcessor{stream: NewStream("", config.Config{}, metric.NewMetric("online_test"), nil).(*stream)}
	payload := make([]byte, 25)
	payload[0] = message.XLogDataByteID
	binary.BigEndian.PutUint64(payload[17:], 1) // Server clock.
	metadata := append(payload, 'Y', 0, 0, 0, 1, 's', 0, 't', 0)
	if err := p.handlePayload(t.Context(), metadata); err != nil {
		t.Fatalf("valid type metadata: %v", err)
	}
	if err := p.handlePayload(t.Context(), metadata[:len(metadata)-1]); err == nil {
		t.Fatal("malformed type metadata was ignored")
	}
}

type onlineDeliverySnapshot struct {
	onlineSnapshot // This test supplies the chunk, so it never calls BeginChunk or ReadChunk.
}

func (onlineDeliverySnapshot) ControlOID() uint32 { return 100 }
func (onlineDeliverySnapshot) SaveCheckpoint(context.Context, *snapshot.OnlineChunk) error {
	return nil
}

func TestOnlineHighEmitsOnlyUntouchedRowsBeforeNextCDCEvent(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	ctx := context.Background()
	var events []string
	s := NewStream("", config.Config{}, metric.NewMetric("online_test"), func(l *ListenerContext) {
		switch m := l.Message.(type) {
		case *format.Update:
			events = append(events, "update")
		case *format.Delete:
			events = append(events, "delete")
		case *format.Snapshot:
			if m.Data["id"] != int64(4) || m.LSN != 20 {
				t.Errorf("unexpected snapshot event: %+v", m)
			}
			events = append(events, "snapshot")
		case *format.Insert:
			events = append(events, "insert")
		}
		_ = l.Ack()
	}).(*stream)
	chunk := &snapshot.OnlineChunk{Schema: "public", Table: "items", Key: "id"}
	for id := int64(1); id <= 4; id++ {
		chunk.Rows = append(chunk.Rows, &format.Snapshot{Data: map[string]any{"id": id}})
	}
	w := &onlineWindow{chunk: chunk, open: true}
	if err := w.indexRows(); err != nil {
		t.Fatal(err)
	}
	s.conn = &standbyCaptureConn{fe: pgproto3.NewFrontend(bytes.NewReader(nil), io.Discard)}
	p := onlineProcessor{stream: s, snapshot: onlineDeliverySnapshot{}, window: w}
	for _, m := range []any{
		&format.Update{
			TableNamespace: "public", TableName: "items", OldTupleType: format.UpdateTupleTypeOld,
			OldDecoded: map[string]any{"id": int64(1)}, NewDecoded: map[string]any{"id": int64(2)},
		},
		&format.Delete{TableNamespace: "public", TableName: "items", OldDecoded: map[string]any{"id": int64(3)}},
		&format.Commit{CommitLSN: 10, TransactionEndLSN: 12},
	} {
		if err := p.processMessage(ctx, &Message{message: m}); err != nil {
			t.Fatal(err)
		}
	}
	p.marker = "high"
	if err := p.commit(ctx, &format.Commit{CommitLSN: 20, TransactionEndLSN: 22}); err != nil {
		t.Fatal(err)
	}
	if err := p.processMessage(ctx, &Message{message: &format.Insert{}}); err != nil {
		t.Fatal(err)
	}
	want := []string{"update", "delete", "snapshot", "insert"}
	for i := range want {
		if len(events) != len(want) || events[i] != want[i] {
			t.Fatalf("delivery = %v, want %v", events, want)
		}
	}
	if p.window != nil || p.done || s.LoadConfirmedXLogPos() != 22 {
		t.Fatalf("window closed = %v, bootstrap done = %v, confirmed = %v", p.window == nil, p.done, s.LoadConfirmedXLogPos())
	}
}

type watermarkTestSnapshot struct {
	onlineDeliverySnapshot
	read func() error
	save func() error
}

func (s watermarkTestSnapshot) ReadChunk(context.Context, *snapshot.OnlineChunk) error {
	return s.read()
}

func (s watermarkTestSnapshot) SaveCheckpoint(context.Context, *snapshot.OnlineChunk) error {
	return s.save()
}

func TestOnlineCommitSendsImmediateWatermarkFeedback(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	for _, marker := range []string{"low", "high", ""} {
		name := marker
		if name == "" {
			name = "ordinary commit"
		}
		t.Run(name, func(t *testing.T) {
			s, conn := newStatusStream(0) // No periodic feedback.
			var steps []string
			s.listenerFunc = func(l *ListenerContext) {
				require.Zero(t, conn.writeCount(), "feedback must not precede the row ACK")
				require.NoError(t, l.Ack())
				steps = append(steps, "row ACK")
			}
			p := onlineProcessor{
				stream: s,
				marker: marker,
				window: &onlineWindow{open: marker == "high", chunk: &snapshot.OnlineChunk{
					Key: "id", Rows: []*format.Snapshot{{Data: map[string]any{"id": int64(1)}}},
				}},
				snapshot: watermarkTestSnapshot{
					read: func() error {
						require.Zero(t, conn.writeCount(), "feedback must not precede the chunk read")
						steps = append(steps, "read chunk")
						return nil
					},
					save: func() error {
						require.Zero(t, conn.writeCount(), "feedback must not precede the checkpoint")
						steps = append(steps, "save checkpoint")
						return nil
					},
				},
			}
			require.NoError(t, p.commit(t.Context(), &format.Commit{CommitLSN: 195, TransactionEndLSN: 200}))
			require.Equal(t, pq.LSN(200), s.LoadConfirmedXLogPos())
			require.Empty(t, p.marker)
			writes, _ := conn.snapshot()
			switch marker {
			case "low":
				require.Equal(t, []string{"read chunk"}, steps)
			case "high":
				require.Equal(t, []string{"row ACK", "save checkpoint"}, steps)
			default:
				require.Empty(t, steps)
				require.Empty(t, writes, "ordinary commits leave feedback to the status updater")
				return
			}
			require.Len(t, writes, 1)
			_, flushed, applied := decodeStatusUpdate(t, writes[0])
			require.Equal(t, uint64(200), flushed)
			require.Equal(t, uint64(200), applied)
		})
	}
}

func TestOnlineCommitHandlesWatermarkFeedbackFailures(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	stepErr := errors.New("snapshot step failed")
	writeErr := errors.New("feedback write failed")
	for _, tt := range []struct {
		name, marker               string
		readErr, saveErr, writeErr error
		wantError                  string
		wantConfirmed              pq.LSN
	}{
		{name: "failed LOW read", marker: "low", readErr: stepErr, wantError: stepErr.Error(), wantConfirmed: 42},
		{name: "failed HIGH checkpoint", marker: "high", saveErr: stepErr, wantError: stepErr.Error(), wantConfirmed: 42},
		{name: "failed feedback write", marker: "high", writeErr: writeErr, wantError: writeErr.Error(), wantConfirmed: 200},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s, conn := newStatusStream(0)
			conn.setWriteErr(tt.writeErr)
			p := onlineProcessor{
				stream: s,
				marker: tt.marker,
				window: &onlineWindow{open: tt.marker == "high", chunk: &snapshot.OnlineChunk{}},
				snapshot: watermarkTestSnapshot{
					read: func() error { return tt.readErr },
					save: func() error { return tt.saveErr },
				},
			}
			err := p.commit(t.Context(), &format.Commit{CommitLSN: 195, TransactionEndLSN: 200})
			require.ErrorContains(t, err, tt.wantError)
			require.Zero(t, conn.writeCount())
			require.Equal(t, tt.wantConfirmed, s.LoadConfirmedXLogPos())
		})
	}
}

func TestOnlineConfirmsOnlyAtCommitBoundary(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	ctx := context.Background()
	var confirmedDuringDelivery []pq.LSN
	var s *stream
	s = NewStream("", config.Config{}, metric.NewMetric("online_test"), func(l *ListenerContext) {
		if err := l.Ack(); err != nil {
			t.Error(err)
		}
		confirmedDuringDelivery = append(confirmedDuringDelivery, s.LoadConfirmedXLogPos())
	}).(*stream)
	p := onlineProcessor{stream: s}
	for _, event := range []*Message{
		{message: &format.Insert{}, walStart: 10, xid: 5, commitLSN: 30},
		{message: &format.Update{}, walStart: 20, xid: 5, commitLSN: 30},
		{message: &format.Commit{CommitLSN: 30, TransactionEndLSN: 35}},
	} {
		if err := p.processMessage(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if len(confirmedDuringDelivery) != 2 || confirmedDuringDelivery[0] != 0 || confirmedDuringDelivery[1] != 0 {
		t.Fatalf("feedback moved before COMMIT: %v", confirmedDuringDelivery)
	}
	if got := s.LoadConfirmedXLogPos(); got != 35 {
		t.Fatalf("confirmed position = %v, want transaction end %v", got, pq.LSN(35))
	}
}

func TestOnlineCancellationDoesNotAcknowledgeUndeliveredEvent(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	ctx, cancel := context.WithCancel(context.Background())
	s := NewStream("", config.Config{}, metric.NewMetric("online_test"), func(*ListenerContext) {
		cancel() // simulate shutdown while the listener still owns the event
	}).(*stream)
	s.UpdateConfirmedXLogPos(7)
	p := onlineProcessor{stream: s}
	err := p.processMessage(ctx, &Message{message: &format.Insert{}, xid: 5, commitLSN: 30})
	if !errors.Is(err, context.Canceled) || s.LoadConfirmedXLogPos() != 7 {
		t.Fatalf("error = %v, confirmed = %v; want canceled with prior feedback", err, s.LoadConfirmedXLogPos())
	}
}

func TestOnlineCommitDoesNotConfirmInvisibleTransaction(t *testing.T) {
	logger.InitLogger(logger.NewSlog(slog.LevelError))
	polled := make(chan struct{})
	visible := make(chan struct{})
	guard, m := testGuard(func(ctx context.Context, _ string) ([]string, error) {
		close(polled)
		select {
		case <-visible:
			return []string{"f", "100:201:"}, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	guard.cfg.Timeout = 2 * time.Second
	s := NewStream("", config.Config{}, m, nil).(*stream)
	s.UpdateConfirmedXLogPos(10)
	p := onlineProcessor{stream: s, guard: guard, xid: 200}
	result := make(chan error, 1)
	go func() {
		result <- p.commit(t.Context(), &format.Commit{CommitLSN: 30, TransactionEndLSN: 35})
	}()
	select {
	case <-polled:
	case <-time.After(time.Second):
		t.Fatal("commit did not check visibility")
	}
	if got := s.LoadConfirmedXLogPos(); got != 10 {
		t.Errorf("confirmed invisible transaction: %s", got)
	}
	close(visible)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if got := s.LoadConfirmedXLogPos(); got != 35 {
		t.Fatalf("confirmed position = %s, want transaction end %s", got, pq.LSN(35))
	}
}
