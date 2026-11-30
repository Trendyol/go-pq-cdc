package replication

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/stretchr/testify/require"
)

func TestOnlineVisibilityPolicyAllPhases(t *testing.T) {
	t.Run("enabled", func(t *testing.T) {
		var calls atomic.Int64
		f := newOnlineFakeTransport()
		r := newOnlineReader(context.Background(), onlineOptions(), f, onlineFakeGate{waitFn: func(context.Context, uint32) error { calls.Add(1); return nil }})
		defer func() { require.NoError(t, r.Close(context.Background())) }()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		onlineFeedTransaction(f, 1, 100)
		_, err := r.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(1), calls.Load(), "guard controls snapshot visibility")
		require.Equal(t, pq.LSN(10), r.Stats().SafeACK, "delivery does not auto-ACK")
		onlineFeedTransaction(f, 2, 200)
		env, err := r.Next(ctx)
		require.NoError(t, err)
		require.Equal(t, int64(2), calls.Load())
		require.Equal(t, pq.LSN(210), env.EndLSN)
		require.Equal(t, pq.LSN(10), r.Stats().SafeACK)
		require.Error(t, r.AdvanceSafeACK(211))
		require.NoError(t, r.AdvanceSafeACK(210))
	})
}
