package replication

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/internal/metric"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq/snapshot"
	"github.com/jackc/pgx/v5/pgconn"
)

// streamOnline owns the replication connection until the bootstrap finishes,
// then hands it to the regular stream at a COMMIT boundary.
type streamOnline struct {
	*stream
	mu      sync.Mutex
	cancel  context.CancelFunc
	done    chan struct{}
	closing bool
}

func NewOnlineStream(dsn string, cfg config.Config, m metric.Metric, listener ListenerFunc) Streamer {
	return &streamOnline{stream: NewStream(dsn, cfg, m, listener).(*stream)}
}

func (s *streamOnline) Open(ctx context.Context) (err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || s.conn.IsClosed() {
		return ErrorNotConnected
	}
	if s.done != nil {
		return errors.New("online replication is already open")
	}
	defer func() {
		if err != nil {
			closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
			defer cancel()
			_ = s.stream.Close(closeCtx)
		}
	}()

	// Use the original slot frontier and keep streaming disabled for this
	// connection; START_REPLICATION options cannot change at handoff.
	repl := New(s.conn)
	if err := repl.start(s.config.Publication.Name, s.config.Slot.Name, 0, s.config.Slot.ProtoVersion, true); err != nil {
		return err
	}
	if err := repl.Test(ctx); err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55006" {
			return ErrorSlotInUse
		}
		return fmt.Errorf("start online replication: %w", err)
	}
	s.conn.Frontend().SetMaxBodyLen(1 << 20)
	online, err := snapshot.OpenOnline(ctx, s.config, s.system)
	if err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	s.cancel, s.done = cancel, make(chan struct{})
	go s.runSnapshot(runCtx, online)
	return nil
}

func (s *streamOnline) runSnapshot(ctx context.Context, online *snapshot.Online) {
	defer close(s.done)
	p := onlineProcessor{stream: s.stream, snapshot: online}
	err := p.run(ctx)
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
	err = errors.Join(err, online.Close(closeCtx))
	cancel()
	if err == nil && ctx.Err() == nil {
		err = s.handoff(ctx, online.ControlOID())
	}
	if err == nil && ctx.Err() == nil {
		return
	}
	closeCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
	defer cancel()
	_ = s.stream.Close(closeCtx)
	if err != nil && ctx.Err() == nil {
		logger.Error("online snapshot failed, restarting stream", "error", err)
		panic(err)
	}
}

func (s *streamOnline) handoff(ctx context.Context, controlOID uint32) error {
	gate, err := openTransactionGate(ctx, s.config, s.system, s.metric)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closing || ctx.Err() != nil {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
		defer cancel()
		return gate.Close(closeCtx)
	}
	s.transactionGate = gate
	listener := s.listenerFunc
	s.listenerFunc = func(l *ListenerContext) {
		// In particular, do not auto-ACK the (published) completion write:
		// that might confirm preceding unacknowledged CDC on the normal path.
		if !isOnlineControlRow(l.Message, controlOID) {
			listener(l)
		}
	}
	// Only the snapshot runner has read the connection so far, and it has
	// stopped exactly after COMMIT. The next frame is for the regular sink.
	s.conn.Frontend().SetMaxBodyLen(0)
	s.runDirect(ctx)
	return nil
}

func (s *streamOnline) Close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, streamShutdownTimeout)
	defer cancel()
	s.mu.Lock()
	s.closing = true
	if s.cancel != nil {
		s.cancel()
	}
	done := s.done
	s.mu.Unlock()
	err := s.stream.Close(ctx)
	if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			err = errors.Join(err, ctx.Err())
		}
	}
	return err
}
