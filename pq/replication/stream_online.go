package replication

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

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
	lifecycleMu sync.Mutex
	onlineDone  chan struct{}
	isClosing   bool
}

// NewOnlineStream creates a stream that bootstraps before starting regular CDC.
func NewOnlineStream(dsn string, cfg config.Config, m metric.Metric, listener ListenerFunc) Streamer {
	return &streamOnline{stream: NewStream(dsn, cfg, m, listener).(*stream)}
}

func (s *streamOnline) Open(ctx context.Context) error {
	s.lifecycleMu.Lock()
	if s.isClosing {
		s.lifecycleMu.Unlock()
		return ErrorNotConnected
	}
	if s.onlineDone != nil {
		s.lifecycleMu.Unlock()
		return errors.New("online replication is already open")
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.stream.cancel, s.onlineDone = cancel, done
	s.lifecycleMu.Unlock()

	fail := func(err error) error {
		defer close(done)
		cancel()
		return errors.Join(err, s.closeStream(ctx))
	}
	if err := s.setupReplication(runCtx); err != nil {
		return fail(err)
	}
	online, err := snapshot.OpenOnline(runCtx, s.config, s.system)
	if err != nil {
		return fail(err)
	}
	s.lifecycleMu.Lock()
	if err := runCtx.Err(); err != nil {
		s.lifecycleMu.Unlock()
		return fail(errors.Join(err, closeOnlineResource(ctx, online.Close)))
	}
	// Repeat the trusted slot position during SQL work and listener waits.
	s.updateBootstrapPosition(online.ConfirmedLSN())
	if s.config.StatusUpdateEvery() > 0 {
		s.startStatusUpdateLoop(runCtx)
	}
	go s.sink(runCtx, online, done)
	s.lifecycleMu.Unlock()
	return nil
}

func (s *streamOnline) setupReplication(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, streamShutdownTimeout)
	defer cancel()
	s.connMu.Lock()
	defer s.connMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.conn.IsClosed() {
		return ErrorNotConnected
	}

	// Use the original slot frontier and keep streaming disabled for this
	// connection; START_REPLICATION options cannot change at handoff.
	if conn, ok := s.conn.(writeDeadliner); ok {
		deadline, _ := ctx.Deadline()
		if writeDeadline := time.Now().Add(standbyStatusWriteTimeout); writeDeadline.Before(deadline) {
			deadline = writeDeadline
		}
		if err := conn.SetWriteDeadline(deadline); err != nil {
			return fmt.Errorf("set online replication write deadline: %w", err)
		}
		defer func() { _ = conn.SetWriteDeadline(time.Time{}) }()
	}
	if err := s.stream.startReplication(ctx, 0, true); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "55006" {
			return ErrorSlotInUse
		}
		return fmt.Errorf("start online replication: %w", err)
	}
	s.conn.Frontend().SetMaxBodyLen(1 << 20)
	return nil
}

func (s *streamOnline) sink(ctx context.Context, online *snapshot.Online, done chan<- struct{}) {
	defer close(done)
	p := onlineProcessor{stream: s.stream, snapshot: online}
	var err error
	if !online.Completed() {
		p.guard, err = s.openBootstrapGuard(ctx)
		if err == nil {
			err = p.sinkLoop(ctx)
			err = errors.Join(err, closeOnlineResource(ctx, p.guard.close))
		}
	}
	err = errors.Join(err, closeOnlineResource(ctx, online.Close))
	if err == nil && ctx.Err() == nil {
		err = s.handoff(ctx, online.ControlOID())
	}
	if err == nil && ctx.Err() == nil {
		return
	}
	statusFailed := s.statusUpdateFailed.Load()
	if statusFailed && err == nil {
		err = errors.New("online snapshot standby status update failed")
	}
	restart := !s.closed.Load() && (ctx.Err() == nil || statusFailed)
	err = errors.Join(err, s.closeStream(ctx))
	if err != nil && restart {
		logger.Error("online snapshot failed, restarting stream", "error", err)
		panic(err)
	}
}

func (s *streamOnline) openBootstrapGuard(ctx context.Context) (*visibilityGuard, error) {
	cfg := s.config.VisibilityGuard
	if cfg.Timeout <= 0 {
		cfg.Timeout = config.DefaultVisibilityTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = config.DefaultVisibilityPollInterval
	}
	openCtx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	// Use only the primary probe. It does not use Enabled, FailMode, or replicas.
	return openVisibilityGuard(openCtx, s.config.DSN(), cfg, s.system.Timeline, s.metric)
}

func (s *streamOnline) handoff(ctx context.Context, controlOID uint32) error {
	gate, err := openTransactionGate(ctx, s.config, s.system, s.metric)
	if err != nil {
		return err
	}
	s.lifecycleMu.Lock()
	if s.isClosing || ctx.Err() != nil {
		s.lifecycleMu.Unlock()
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
		defer cancel()
		return gate.close(closeCtx)
	}
	defer s.lifecycleMu.Unlock()
	s.transactionGate = gate
	s.isInternalMessage = func(msg any) bool {
		return isOnlineControlRow(msg, controlOID)
	}
	// Only the snapshot runner has read the connection so far, and it has
	// stopped exactly after COMMIT. The next frame is for the regular sink.
	s.conn.Frontend().SetMaxBodyLen(0)
	s.stream.runDirect(ctx)
	return nil
}

func (s *streamOnline) closeStream(ctx context.Context) error {
	return closeOnlineResource(ctx, s.stream.Close)
}

func closeOnlineResource(ctx context.Context, closeResource func(context.Context) error) error {
	closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
	defer cancel()
	return closeResource(closeCtx)
}

func (s *streamOnline) Close(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, streamShutdownTimeout)
	defer cancel()
	s.lifecycleMu.Lock()
	s.isClosing = true
	if s.stream.cancel != nil {
		s.stream.cancel()
	}
	done := s.onlineDone
	s.lifecycleMu.Unlock()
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
