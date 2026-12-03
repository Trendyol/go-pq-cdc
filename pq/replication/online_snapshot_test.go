package replication

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/internal/metric"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/snapshot"
)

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
	w, err := newOnlineWindow(chunk)
	if err != nil {
		t.Fatal(err)
	}
	p := onlineProcessor{stream: s, window: w, marker: "low"}
	if err := p.commit(ctx, &format.Commit{CommitLSN: 5, TransactionEndLSN: 6}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []any{
		&format.Update{
			TableNamespace: "public", TableName: "items", OldTupleType: format.UpdateTupleTypeOld,
			OldDecoded: map[string]any{"id": int64(1)}, NewDecoded: map[string]any{"id": int64(2)},
		},
		&format.Delete{TableNamespace: "public", TableName: "items", OldDecoded: map[string]any{"id": int64(3)}},
		&format.Commit{CommitLSN: 10, TransactionEndLSN: 12},
	} {
		if err := p.process(ctx, &Message{message: m}); err != nil {
			t.Fatal(err)
		}
	}
	p.marker = "high"
	if err := p.commit(ctx, &format.Commit{CommitLSN: 20, TransactionEndLSN: 22}); err != nil {
		t.Fatal(err)
	}
	if err := p.process(ctx, &Message{message: &format.Insert{}}); err != nil {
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
		if err := p.process(ctx, event); err != nil {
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
	err := p.process(ctx, &Message{message: &format.Insert{}, walStart: 10, xid: 5, commitLSN: 30})
	if !errors.Is(err, context.Canceled) || s.LoadConfirmedXLogPos() != 7 {
		t.Fatalf("error = %v, confirmed = %v; want canceled with prior feedback", err, s.LoadConfirmedXLogPos())
	}
}
