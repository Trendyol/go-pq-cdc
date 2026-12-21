// Command snapshot-h2h measures one connector against a dedicated PostgreSQL fixture.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/Trendyol/go-pq-cdc/pq/slot"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	mode := flag.String("mode", "online", "online or legacy")
	port := flag.Int("port", 5432, "PostgreSQL port")
	metric := flag.Int("metrics", 18081, "connector metrics port")
	output := flag.String("output", "samples.jsonl", "output evidence")
	duration := flag.Duration("duration", 5*time.Minute, "load duration")
	rows := flag.Int64("rows", 10_000_000, "seeded row count")
	rate := flag.Int64("rate", 20_000, "target row updates per second (multiple of 100)")
	single := flag.Bool("single", false, "one autocommit SQL UPDATE per row; record writer latency")
	chunkSize := flag.Int64("chunk-size", 1000, "maximum rows per snapshot chunk")
	stopFile := flag.String("paired-stop-file", "", "fresh shared path prefix: stop both writers after both snapshots reach END")
	flag.Parse()
	if *stopFile != "" {
		for _, mode := range []string{"online", "legacy"} {
			for _, phase := range []string{"snapshot", "tombstone"} {
				path := pairedMarkerPath(*stopFile, mode, phase)
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					log.Fatalf("paired marker %s must not already exist (stat: %v)", path, err)
				}
			}
		}
	}
	if *chunkSize <= 0 {
		log.Fatal("chunk size must be positive")
	}
	if *rate <= 0 || *rate%100 != 0 || *rows < 2 || *rate/100 >= *rows || *duration <= 0 || *duration%(10*time.Millisecond) != 0 {
		log.Fatal("invalid rate, duration, or seed size")
	}
	timeout := *duration + 15*time.Minute
	if *stopFile != "" {
		timeout = 45 * time.Minute // safety deadline; never trigger a tombstone on timeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cfg := config.Config{Host: "127.0.0.1", Port: *port, Username: "postgres", Password: os.Getenv("PGPASSWORD"), Database: "postgres"}
	cfg.Metric.Port = *metric
	items := publication.Table{Schema: "public", Name: "items", ReplicaIdentity: publication.ReplicaIdentityFull}
	cfg.Publication = publication.Config{Name: "bench_pub", Tables: publication.Tables{items}, Operations: publication.OperationOptions}
	cfg.Slot = slot.Config{Name: "bench_slot", CreateIfNotExists: *mode == "legacy", ProtoVersion: 2}
	cfg.Snapshot = config.SnapshotConfig{Enabled: true, Mode: config.SnapshotModeInitial, ChunkSize: *chunkSize, Tables: publication.Tables{items}}
	poolSize := 12
	if *single {
		poolSize = 36
	}
	db, err := pgxpool.New(ctx, fmt.Sprintf("%s&pool_max_conns=%d", cfg.DSNWithoutSSL(), poolSize))
	check(err)
	defer db.Close()
	var version string
	var count int64
	check(db.QueryRow(ctx, `SELECT current_setting('server_version'), count(*) FROM items`).Scan(&version, &count))
	if count != *rows {
		log.Fatalf("expected %d seed rows, found %d", *rows, count)
	}
	switch *mode {
	case "online":
		cfg.Snapshot.Strategy = config.SnapshotStrategyOnline
		cfg.Publication.Tables = append(cfg.Publication.Tables, publication.Table{Schema: "public", Name: "cdc_online_snapshot"})
		_, err = db.Exec(ctx, `CREATE TABLE public.cdc_online_snapshot(slot_name text PRIMARY KEY, initial_lsn pg_lsn NOT NULL, scope text NOT NULL DEFAULT '', token text NOT NULL DEFAULT '', phase text NOT NULL DEFAULT '', completed boolean NOT NULL DEFAULT false, table_checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb); CREATE PUBLICATION bench_pub FOR TABLE items, public.cdc_online_snapshot; `)
		check(err)
		_, err = db.Exec(ctx, `SELECT pg_create_logical_replication_slot('bench_slot','pgoutput')`)
		check(err)
		_, err = db.Exec(ctx, `INSERT INTO public.cdc_online_snapshot(slot_name,initial_lsn) SELECT slot_name,confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name='bench_slot'`)
		check(err)
	case "legacy":
		_, err = db.Exec(ctx, `CREATE PUBLICATION bench_pub FOR TABLE items`)
		check(err)
	default:
		log.Fatal("unknown mode")
	}
	f, err := os.Create(*output)
	check(err)
	defer f.Close()
	start := time.Now()
	var lock sync.Mutex
	enc := json.NewEncoder(f)
	emit := func(kind string, fields map[string]any) {
		lock.Lock()
		defer lock.Unlock()
		fields["event"] = kind
		fields["s"] = time.Since(start).Seconds()
		check(enc.Encode(fields))
	}
	var reads, updates, committed, offered atomic.Int64
	var begin, end, marker, first, loadEnded atomic.Bool
	begun := make(chan struct{})
	done := make(chan struct{})
	var finished sync.Once
	finish := func() {
		if end.Load() && marker.Load() {
			finished.Do(func() { close(done) })
		}
	}
	connector, err := cdc.NewConnector(ctx, cfg, func(l *replication.ListenerContext) {
		var event string
		switch m := l.Message.(type) {
		case *format.Snapshot:
			switch m.EventType {
			case format.SnapshotEventTypeBegin:
				if begin.CompareAndSwap(false, true) {
					event = "snapshot_begin"
				}
			case format.SnapshotEventTypeEnd:
				event = "snapshot_end"
			case format.SnapshotEventTypeData:
				reads.Add(1)
			}
		case *format.Update:
			if m.TableName == "items" {
				if m.NewDecoded["stop"] == true {
					event = "tombstone_seen"
				} else {
					updates.Add(1)
					if first.CompareAndSwap(false, true) {
						event = "first_cdc"
					}
				}
			}
		}
		check(l.Ack())
		if event != "" {
			emit(event, map[string]any{"snapshot_rows": reads.Load(), "cdc_updates": updates.Load()})
		}
		switch event {
		case "snapshot_begin":
			close(begun)
		case "snapshot_end":
			end.Store(true)
			if *stopFile != "" {
				check(markPairedPhase(*stopFile, *mode, "snapshot"))
			}
		case "tombstone_seen":
			if *stopFile != "" {
				check(markPairedPhase(*stopFile, *mode, "tombstone"))
			}
			marker.Store(true)
		}
		finish()
	})
	check(err)
	start = time.Now()
	emit("start", map[string]any{"mode": *mode, "postgres": version, "rows": *rows, "chunk_size": *chunkSize, "target_updates_per_s": *rate, "duration_s": duration.Seconds(), "one_update_per_transaction": *single, "stop_on_both_snapshot_ends": *stopFile != ""})
	exited := make(chan struct{})
	go func() { connector.Start(ctx); close(exited) }()
	var sampleMu sync.Mutex
	lastCPU, lastCPUTime := processCPU(), time.Now()
	sample := func() {
		sampleMu.Lock()
		defer sampleMu.Unlock()
		var retained, lag int64
		err := db.QueryRow(ctx, `SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint, pg_wal_lsn_diff(pg_current_wal_lsn(),confirmed_flush_lsn)::bigint FROM pg_replication_slots WHERE slot_name='bench_slot'`).Scan(&retained, &lag)
		data := map[string]any{"snapshot_rows": reads.Load(), "cdc_updates": updates.Load(), "committed_updates": committed.Load(), "offered_updates": offered.Load()}
		if err == nil {
			data["retained_wal_bytes"] = retained
			data["unconfirmed_wal_bytes"] = lag
		}
		if *stopFile != "" {
			now, cpu := time.Now(), processCPU()
			data["process_cpu_percent"] = 100 * (cpu - lastCPU) / now.Sub(lastCPUTime).Seconds()
			lastCPU, lastCPUTime = cpu, now
			out, err := exec.CommandContext(ctx, "ps", "-o", "rss=", "-p", strconv.Itoa(os.Getpid())).Output()
			if rss, parseErr := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64); err == nil && parseErr == nil {
				data["process_rss_bytes"] = rss * 1024
			}
		}
		emit("sample", data)
	}
	samplesDone := make(chan struct{})
	stopSamples := make(chan struct{})
	go func() {
		defer close(samplesDone)
		t := time.NewTicker(time.Second)
		defer t.Stop()
		for {
			select {
			case <-stopSamples:
				return
			case <-t.C:
				sample()
			}
		}
	}()
	select {
	case <-begun:
	case <-exited:
		log.Fatal("connector exited before snapshot began")
	case <-ctx.Done():
		log.Fatal(ctx.Err())
	}
	loadDone := make(chan struct{})
	go func() {
		defer close(loadDone)
		emit("load_start", map[string]any{})
		offerEnd := func() {
			emit("offer_end", map[string]any{"committed_updates": committed.Load(), "offered_updates": offered.Load()})
		}
		if *single {
			latency := loadSingle(ctx, db, *duration, *rows, *rate, &offered, &committed, &end, offerEnd, *stopFile)
			path := filepath.Join(filepath.Dir(*output), *mode+"-writer.json")
			f, err := os.Create(path)
			check(err)
			check(json.NewEncoder(f).Encode(latency))
			check(f.Close())
		} else {
			load(ctx, db, *duration, *rows, *rate, &offered, &committed, offerEnd, *stopFile)
		}
		loadEnded.Store(true)
		emit("load_end", map[string]any{"committed_updates": committed.Load(), "offered_updates": offered.Load()})
		tag, err := db.Exec(ctx, `UPDATE items SET stop=true WHERE id=$1 AND NOT stop`, *rows)
		check(err)
		if tag.RowsAffected() != 1 {
			log.Fatal("tombstone did not update exactly one row")
		}
		emit("tombstone_committed", map[string]any{"snapshot_rows": reads.Load()})
	}()
	select {
	case <-done:
	case <-exited:
		log.Fatal("connector exited before snapshot and tombstone")
	case <-ctx.Done():
		log.Fatal(ctx.Err())
	}
	<-loadDone
	if !loadEnded.Load() {
		log.Fatal("tombstone received before load stopped")
	}
	if *stopFile != "" {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			both, err := bothReachedPhase(*stopFile, "tombstone")
			check(err)
			if both {
				emit("both_tombstones_seen", map[string]any{})
				break
			}
			select {
			case <-ticker.C:
			case <-exited:
				log.Fatal("connector exited before both tombstones were acknowledged")
			case <-ctx.Done():
				log.Fatal(ctx.Err())
			}
		}
	}
	sample()
	connector.Close()
	<-exited
	close(stopSamples)
	<-samplesDone
	emit("stream_finished", map[string]any{"snapshot_rows": reads.Load(), "cdc_updates": updates.Load(), "committed_updates": committed.Load(), "offered_updates": offered.Load()})
	if updates.Load() != committed.Load() {
		log.Fatalf("CDC count mismatch: %d != %d", updates.Load(), committed.Load())
	}
}

func load(ctx context.Context, db *pgxpool.Pool, duration time.Duration, rows, rate int64, offered, committed *atomic.Int64, offerEnd func(), stopFile string) {
	batchSize := rate / 100
	const interval = 10 * time.Millisecond
	batches := int64(duration / interval)
	jobs := make(chan int64, 64)
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for n := range jobs {
				tag, err := db.Exec(ctx, `WITH keys AS MATERIALIZED (
					SELECT ((i * 7919) % ($1::bigint - 1)) + 1 AS id
					FROM generate_series($2::bigint, $3::bigint) AS g(i)
				) UPDATE items SET revision=revision+1 FROM keys WHERE items.id=keys.id`, rows, n*batchSize, (n+1)*batchSize-1)
				check(err)
				if tag.RowsAffected() != batchSize {
					log.Fatalf("batch %d updated %d rows, expected %d", n, tag.RowsAffected(), batchSize)
				}
				committed.Add(batchSize)
			}
		})
	}
	start := time.Now()
	for n := int64(0); stopFile != "" || n < batches; n++ {
		time.Sleep(time.Until(start.Add(time.Duration(n) * interval)))
		check(ctx.Err())
		if stopFile != "" {
			ended, err := bothReachedPhase(stopFile, "snapshot")
			check(err)
			if ended {
				break
			}
		}
		select {
		case jobs <- n:
			offered.Add(batchSize)
		default:
		}
	}
	if stopFile == "" {
		time.Sleep(time.Until(start.Add(duration)))
	}
	offerEnd()
	close(jobs)
	workers.Wait()
}

func processCPU() float64 {
	var usage syscall.Rusage
	check(syscall.Getrusage(syscall.RUSAGE_SELF, &usage))
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / float64(time.Second)
}

func check(err error) {
	if err != nil {
		log.Fatalf("benchmark: %v", err)
	}
}
