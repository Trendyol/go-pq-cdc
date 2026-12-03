package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/internal/metric"
	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
)

// transactionGate owns primary visibility and replica replay checks for one
// replication session. Wait must be called sequentially. Create a fresh gate
// for each session so accepted transaction state cannot survive a restart.
// The caller must stop in-flight waits before calling Close.
type transactionGate struct {
	primary  *visibilityGuard
	replicas *replicaGuard
	cfg      config.VisibilityGuardConfig
	metric   metric.Metric

	lastXID       uint32
	lastCommitLSN pq.LSN
	accepted      bool
}

// openTransactionGate must be called after replication setup identifies the
// source. A disabled gate is a no-op and does not open any connections.
func openTransactionGate(ctx context.Context, cfg config.Config, system *pq.IdentifySystemResult, m metric.Metric) (*transactionGate, error) {
	g := &transactionGate{cfg: cfg.VisibilityGuard, metric: m}
	if !g.cfg.Enabled {
		return g, nil
	}
	if system == nil {
		return nil, fmt.Errorf("%w: transaction gate requires source identification", ErrVisibilityGuard)
	}

	primary, err := openVisibilityGuard(ctx, cfg.DSN(), g.cfg, system.Timeline, m)
	if err != nil {
		return nil, fmt.Errorf("visibility guard: %w", err)
	}
	g.primary = primary

	// Replica replay checks depend on the primary guard's source validation
	// and share its timeout budget and fail-open/fail-closed policy.
	if len(g.cfg.Replicas) > 0 {
		replicas, err := openReplicaGuard(ctx, cfg, system, m)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("replica guard: %w", err), g.Close(ctx))
		}
		g.replicas = replicas
	}
	return g, nil
}

// Wait permits dispatch once per consecutive (xid, commitLSN) pair. It caches
// only the last accepted transaction, not all previously seen transactions.
func (g *transactionGate) Wait(ctx context.Context, xid uint32, commitLSN pq.LSN) error {
	if g.primary == nil {
		return nil
	}
	if g.accepted && g.lastXID == xid && g.lastCommitLSN == commitLSN {
		return nil
	}
	if err := g.wait(ctx, xid, commitLSN); err != nil {
		return err
	}

	// Cache policy acceptance, not just proven visibility. A fail-open timeout
	// also permits dispatch and must be cached; otherwise every remaining
	// message in this transaction repeats the timeout, logs, and metrics.
	// Errors (including cancellation) never update the accepted transaction.
	g.lastXID = xid
	g.lastCommitLSN = commitLSN
	g.accepted = true
	return nil
}

func (g *transactionGate) wait(ctx context.Context, xid uint32, commitLSN pq.LSN) error {
	if xid == 0 || commitLSN == 0 {
		return fmt.Errorf("%w: message without a decoded BEGIN (xid %d, commitLSN %s)", ErrVisibilityGuard, xid, commitLSN)
	}

	start := time.Now()
	err := g.primary.wait(ctx, xid)
	if err == nil && g.replicas != nil {
		err = g.replicas.wait(ctx, xid, commitLSN, start.Add(g.cfg.Timeout))
	}
	g.metric.ObserveVisibilityWait(time.Since(start))
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrVisibilityTimeout) && g.cfg.FailMode == config.VisibilityFailOpen:
		logger.Warn("visibility guard timeout, dispatching anyway (failMode: open)", "xid", xid, "error", err)
		g.metric.VisibilityFailOpenIncrement()
		return nil
	default:
		return fmt.Errorf("%w: %w", ErrVisibilityGuard, err)
	}
}

// Close releases both guards, attempting both even when one close fails.
// Cancellation and processing-goroutine shutdown remain the caller's job.
func (g *transactionGate) Close(ctx context.Context) error {
	var errs []error
	if g.primary != nil {
		if err := g.primary.close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close visibility guard: %w", err))
		}
	}
	if g.replicas != nil {
		if err := g.replicas.close(ctx); err != nil {
			errs = append(errs, fmt.Errorf("close replica guard: %w", err))
		}
	}
	return errors.Join(errs...)
}
