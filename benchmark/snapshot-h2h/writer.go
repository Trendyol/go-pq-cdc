package main

import (
	"context"
	"log"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

const singleWorkers = 32

type writerSample struct {
	response       time.Duration
	endToEnd       time.Duration
	duringSnapshot bool
}

type distribution struct {
	Count                 int     `json:"count"`
	MeanMS                float64 `json:"mean_ms"`
	P50MS                 float64 `json:"p50_ms"`
	P90MS                 float64 `json:"p90_ms"`
	P99MS                 float64 `json:"p99_ms"`
	P999MS                float64 `json:"p999_ms"`
	MaxMS                 float64 `json:"max_ms"`
	SlowestPermilleMeanMS float64 `json:"slowest_permille_mean_ms"`
}

type writerReport struct {
	Response       distribution `json:"response"`
	EndToEnd       distribution `json:"scheduled_to_commit"`
	DuringSnapshot distribution `json:"response_during_snapshot"`
	AfterSnapshot  distribution `json:"response_after_snapshot"`
	Scheduled      int64        `json:"scheduled"`
	Dropped        int64        `json:"dropped"`
	Workers        int          `json:"workers"`
}

func summarize(values []time.Duration) distribution {
	if len(values) == 0 {
		return distribution{}
	}
	slices.Sort(values)
	n := len(values)
	ms := func(v time.Duration) float64 { return float64(v) / float64(time.Millisecond) }
	percentile := func(p float64) float64 { return ms(values[int(math.Ceil(float64(n)*p))-1]) }
	var total, tail float64
	tailCount := (n + 999) / 1000
	for i, v := range values {
		total += ms(v)
		if i >= n-tailCount {
			tail += ms(v)
		}
	}
	return distribution{Count: n, MeanMS: total / float64(n), P50MS: percentile(.50), P90MS: percentile(.90), P99MS: percentile(.99), P999MS: percentile(.999), MaxMS: ms(values[n-1]), SlowestPermilleMeanMS: tail / float64(tailCount)}
}

func pairedMarkerPath(prefix, mode, phase string) string {
	return prefix + "." + mode + "." + phase + ".complete"
}

func markPairedPhase(prefix, mode, phase string) error {
	f, err := os.OpenFile(pairedMarkerPath(prefix, mode, phase), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	return f.Close()
}

func bothReachedPhase(prefix, phase string) (bool, error) {
	for _, mode := range []string{"online", "legacy"} {
		if _, err := os.Stat(pairedMarkerPath(prefix, mode, phase)); err != nil {
			if os.IsNotExist(err) {
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

func loadSingle(ctx context.Context, db *pgxpool.Pool, duration time.Duration, rows, rate int64, offered, committed *atomic.Int64, snapshotEnded *atomic.Bool, offerEnd func(), stopFile string) writerReport {
	type job struct {
		n         int64
		scheduled time.Time
	}
	const interval = 10 * time.Millisecond
	jobs := make(chan job, 1024)
	var workers sync.WaitGroup
	results := make([][]writerSample, singleWorkers)
	for i := range results {
		workers.Go(func() {
			conn, err := db.Acquire(ctx)
			check(err)
			defer conn.Release()
			samples := make([]writerSample, 0, int(duration.Seconds()*float64(rate))/singleWorkers)
			for j := range jobs {
				id := (j.n*7919)%(rows-1) + 1
				during := !snapshotEnded.Load()
				start := time.Now()
				tag, err := conn.Exec(ctx, `UPDATE items SET revision=revision+1 WHERE id=$1`, id)
				end := time.Now()
				check(err)
				if tag.RowsAffected() != 1 {
					log.Fatalf("update %d affected %d rows", j.n, tag.RowsAffected())
				}
				samples = append(samples, writerSample{end.Sub(start), end.Sub(j.scheduled), during})
				committed.Add(1)
			}
			results[i] = samples
		})
	}
	start := time.Now()
	perTick := rate / 100
	var dropped, batch int64
	for ; stopFile != "" || batch < int64(duration/interval); batch++ {
		scheduled := start.Add(time.Duration(batch) * interval)
		time.Sleep(time.Until(scheduled))
		check(ctx.Err())
		if stopFile != "" {
			ended, err := bothReachedPhase(stopFile, "snapshot")
			check(err)
			if ended {
				break
			}
		}
		for i := range perTick {
			select {
			case jobs <- job{batch*perTick + i, scheduled}:
				offered.Add(1)
			default:
				dropped++
			}
		}
	}
	if stopFile == "" {
		time.Sleep(time.Until(start.Add(duration)))
	}
	offerEnd()
	close(jobs)
	workers.Wait()
	var response, endToEnd, during, after []time.Duration
	for _, samples := range results {
		for _, s := range samples {
			response = append(response, s.response)
			endToEnd = append(endToEnd, s.endToEnd)
			if s.duringSnapshot {
				during = append(during, s.response)
			} else {
				after = append(after, s.response)
			}
		}
	}
	return writerReport{summarize(response), summarize(endToEnd), summarize(during), summarize(after), batch * perTick, dropped, singleWorkers}
}
