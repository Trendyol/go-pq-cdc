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

// transactionGate owns the visibility guards and caches the last accepted
// transaction. Wait is called only by the ordered stream processor.
type transactionGate struct {
	primary  *visibilityGuard
	replicas *replicaGuard
	cfg      config.VisibilityGuardConfig
	metric   metric.Metric

	lastXID       uint32
	lastCommitLSN pq.LSN
	accepted      bool
}

func openTransactionGate(
	ctx context.Context,
	cfg config.Config,
	system *pq.IdentifySystemResult,
	m metric.Metric,
) (transactionGate, error) {
	gate := transactionGate{cfg: cfg.VisibilityGuard, metric: m}
	if !cfg.VisibilityGuard.Enabled {
		return gate, nil
	}
	if system == nil {
		return gate, fmt.Errorf("%w: transaction gate requires source identification", ErrVisibilityGuard)
	}

	primary, err := openVisibilityGuard(ctx, cfg.DSN(), cfg.VisibilityGuard, system.Timeline, m)
	if err != nil {
		return gate, fmt.Errorf("visibility guard: %w", err)
	}
	gate.primary = primary
	logger.Info("visibility guard enabled",
		"failMode", gate.cfg.FailMode,
		"timeout", gate.cfg.Timeout,
		"pollInterval", gate.cfg.PollInterval,
	)

	if len(cfg.VisibilityGuard.Replicas) == 0 && cfg.VisibilityGuard.ResolveReplicas == nil {
		return gate, nil
	}
	replicas, err := openReplicaGuard(ctx, cfg, system, m)
	if err != nil {
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamShutdownTimeout)
		defer cancel()
		return transactionGate{}, errors.Join(fmt.Errorf("replica guard: %w", err), gate.close(closeCtx))
	}
	gate.replicas = replicas
	if gate.cfg.ResolveReplicas != nil {
		logger.Info("replica guard enabled", "discovery", true, "refreshInterval", replicas.refreshInterval())
	} else {
		logger.Info("replica guard enabled", "replicas", gate.cfg.Replicas)
	}
	return gate, nil
}

// Wait checks each transaction once. XIDs wrap, so the commit LSN is part of
// the cache key. Fail-open timeouts count as accepted; other errors do not.
func (g *transactionGate) Wait(ctx context.Context, xid uint32, commitLSN pq.LSN) error {
	alreadyAccepted := g.accepted && g.lastXID == xid && g.lastCommitLSN == commitLSN
	if g.primary == nil || alreadyAccepted {
		return nil
	}
	if err := g.wait(ctx, xid, commitLSN); err != nil {
		return err
	}
	g.lastXID, g.lastCommitLSN, g.accepted = xid, commitLSN, true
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
	if err != nil {
		if !errors.Is(err, ErrVisibilityTimeout) || g.cfg.FailMode != config.VisibilityFailOpen {
			return fmt.Errorf("%w: %w", ErrVisibilityGuard, err)
		}
		logger.Warn("visibility guard timeout, dispatching anyway (failMode: open)", "xid", xid, "error", err)
		g.metric.VisibilityFailOpenIncrement()
	}

	return nil
}

func (g *transactionGate) close(ctx context.Context) error {
	var primaryErr, replicaErr error
	if g.primary != nil {
		if err := g.primary.close(ctx); err != nil {
			primaryErr = fmt.Errorf("close visibility guard: %w", err)
		}
		logger.Info("visibility guard connection closed")
	}
	if g.replicas != nil {
		if err := g.replicas.close(ctx); err != nil {
			replicaErr = fmt.Errorf("close replica guard: %w", err)
		}
		logger.Info("replica guard connections closed")
	}
	return errors.Join(primaryErr, replicaErr)
}
