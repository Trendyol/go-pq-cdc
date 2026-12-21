# Online vs. legacy snapshot benchmark

Two dedicated PostgreSQL containers run in parallel with the same image, settings, and resource limits. Each starts with 10 million rows and uses a chunk size of 1,000. Updates start on each connector's first snapshot BEGIN. The current driver schedules one batch every 10 ms for five minutes, with eight workers and one transaction per batch. At `-rate 20000`, each statement updates 200 rows (20,000 row updates/s offered). The original 5,000-target run used 50 individual SQL updates per batch rather than one set-based statement. A bounded queue drops batches if the source cannot keep up; the results record scheduled-and-queued and committed updates, not just the target rate.

After all queued batches commit, the driver updates a reserved row (`stop=true`). This benchmark tombstone is an UPDATE, not a DELETE or a null Kafka record. Each driver acknowledges its own tombstone, waits for snapshot END if necessary, shuts down the connector, and checks that the number of delivered application updates matches the committed count. The listener counts and acknowledges events in memory; it does not model external sink costs or verify final row images.

## Run on fresh fixtures

Run these commands from the repository root. You need Go, Podman, and Python 3. The benchmark has its own Go module and builds against the library in this checkout.

```sh
(cd benchmark/snapshot-h2h && go build -mod=readonly -o /tmp/pqcdc-snapshot-h2h .)
mkdir -p /tmp/h2h-results
for mode in online legacy; do
  podman run -d --name "h2h-$mode" --cpus=3 --memory=2g \
    -p 127.0.0.1::5432 -e POSTGRES_PASSWORD=benchmark \
    docker.io/library/postgres:16-alpine \
    -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 \
    -c shared_buffers=256MB -c max_wal_size=2GB
done
for mode in online legacy; do
  (
    until podman exec "h2h-$mode" pg_isready -h 127.0.0.1 -U postgres; do sleep 1; done
    podman exec "h2h-$mode" psql -U postgres -v ON_ERROR_STOP=1 -c '
      CREATE TABLE items (id bigint PRIMARY KEY, revision bigint NOT NULL,
                          payload text NOT NULL, stop boolean NOT NULL DEFAULT false);
      ALTER TABLE items REPLICA IDENTITY FULL;'
    podman exec "h2h-$mode" psql -U postgres -v ON_ERROR_STOP=1 -c \
      "INSERT INTO items SELECT i, 0, repeat('x',64), false FROM generate_series(1,10000000) i"
    podman exec "h2h-$mode" psql -U postgres -v ON_ERROR_STOP=1 -c 'VACUUM ANALYZE items'
  ) &
done
wait
for mode in online legacy; do
  port=$(podman port "h2h-$mode" 5432/tcp | cut -d: -f2)
  case "$mode" in online) metrics=18081 ;; legacy) metrics=18082 ;; esac
  (
    PGPASSWORD=benchmark /tmp/pqcdc-snapshot-h2h -rate 20000 -mode "$mode" -port "$port" \
      -metrics "$metrics" -output "/tmp/h2h-results/$mode.jsonl"
    echo $? > "/tmp/h2h-results/$mode.exit"
  ) &
done
wait
python3 benchmark/snapshot-h2h/report.py /tmp/h2h-results
```

## Stop load when both snapshots finish

For the 20,000-row chunk comparison, pass `-single -rate 20000 -chunk-size 20000 -paired-stop-file /tmp/h2h-results/snapshot` to both drivers. Use a fresh shared directory. Both drivers keep offering updates until both snapshots reach END. Each then finishes its queued writes and commits its own tombstone. In paired mode, `-duration` does not stop the load; a 45-minute safety deadline aborts the run instead. Omit `-paired-stop-file` for a fixed-duration run.

## Measured run

The tables below record earlier runs. Generate fresh JSONL and SVG files with the commands above. Earlier online implementations used table locks, so their lock-wait results do not describe the current implementation.

Both containers ran PostgreSQL 16.15 with identical image digests, server arguments, and limits (3 CPUs, 2 GiB). Times below are relative to each connector's start.

| Metric | Online | Legacy |
|---|---:|---:|
| First application CDC event | 0.06 s | 115.49 s |
| Snapshot END | 303.30 s | 114.42 s |
| Tombstone acknowledged | 300.05 s | 300.35 s |
| Connector closed | 303.30 s | 300.65 s |
| Application updates committed and delivered | 1,322,550 | 1,410,700 |
| Achieved updates/s | 4,408 | 4,702 |
| Peak slot-retained WAL | 0.77 GiB | 2.06 GiB |

The five-minute load was scheduled at 5,000 updates/s per source, but neither side sustained that target. The bounded queue dropped work on both sides, so the measured load was not identical. Both connectors delivered every committed application update. Online acknowledged its tombstone before snapshot END and closed only after END.

## Measured run: 20,000 updates/s target

| Metric | Online | Legacy |
|---|---:|---:|
| First CDC update | 0.12 s | 318.29 s |
| Snapshot END | 371.77 s | 317.20 s |
| Tombstone commit to ACK | <1 ms | 93.62 s |
| Connector closed | 371.77 s | 394.35 s |
| Committed and delivered | 5,789,800 | 5,549,800 |
| Achieved updates/s | 19,299 | 18,498 |
| Peak sampled CDC backlog | 800 | 5,549,800 |
| Peak slot-retained WAL | 3.21 GiB | 17.23 GiB |

Both runs used fresh PostgreSQL 16.15 containers with matching settings and limits. Neither sustained the target, and the batch shape differs from the 5,000-target run. Online acknowledged the tombstone immediately but waited for snapshot END before closing. Legacy's snapshot finished first, but its CDC backlog took longer to drain.

## Measured run: one update per transaction, 20,000 TPS target

To reproduce, use `-single -rate 20000` on both drivers and add `-c log_lock_waits=on -c deadlock_timeout=5ms` to both PostgreSQL invocations. This mode uses 32 dedicated writer connections per source. Each request is one single-row autocommit `UPDATE`; SQL response time runs from `Exec` to return and includes commit time, but not the load-generator queue. The JSON includes schedule-to-commit latency separately. Percentiles use nearest rank; the slowest 0.1% average includes the slowest `ceil(N / 1000)` requests. No latency is assigned to dropped requests.

| Metric | Online | Legacy |
|---|---:|---:|
| Committed TPS during the five-minute offer window | 2,968 | 2,452 |
| Total commits, including queue drain | 891,322 | 736,524 |
| Dropped offers | 5,108,678 | 5,263,476 |
| Mean SQL response | 10.78 ms | 13.04 ms |
| p50 | 9.12 ms | 10.14 ms |
| p90 | 20.56 ms | 22.61 ms |
| p99 | 26.90 ms | 29.88 ms |
| p99.9 | 42.19 ms | 47.09 ms |
| Slowest 0.1% average | 53.28 ms | 59.59 ms |
| Snapshot END | 349.88 s | 352.27 s |
| Connector closed | 349.89 s | 383.22 s |
| Peak slot-retained WAL | 1.07 GiB | 5.56 GiB |

All measured writer requests started before snapshot END. PostgreSQL logged 3,805 writer waits for `RowExclusiveLock` on `items` in the online run, all naming the snapshot session as the lock holder; the longest logged acquisition took 36.782 ms. Legacy logged none at the same threshold. Short waits can go unlogged. This confirms the lock can delay individual writes, but the online path still had lower overall writer latency in this run. The two strategies do different work and achieved different write rates, so this does not isolate the lock's net cost.

## Measured run: 10,000-row chunks, single-row autocommit

Use `-single -rate 20000 -chunk-size 10000` with the same fixture and lock logging as the 1,000-row run.

| Metric | Online | Legacy |
|---|---:|---:|
| Committed TPS during the five-minute offer window | 2,641 | 2,656 |
| Snapshot rows at last sample before tombstone commit | 1,499,974 | 10,000,000 |
| Snapshot END | 313.23 s | 169.70 s |
| Connector closed | 313.23 s | 301.22 s |
| Peak slot-retained WAL | 1.13 GiB | 4.40 GiB |
| Mean SQL response | 12.11 ms | 12.04 ms |
| p50 | 11.03 ms | 10.58 ms |
| p90 | 18.74 ms | 17.09 ms |
| p99 | 28.64 ms | 28.54 ms |
| p99.9 | 52.49 ms | 52.90 ms |
| Slowest 0.1% average | 76.21 ms | 76.30 ms |

Online delivered 9.4× as many snapshot rows before the tombstone as in the 1,000-row run (about 5,000 vs. 532 snapshot rows/s over the write window). Legacy completed its snapshot before the tombstone, so its writer distribution combines time during and after the snapshot. Neither side sustained the offered 20,000 TPS; both delivered all committed updates. PostgreSQL logged 4,546 online writer lock waits above the 5 ms threshold (longest acquisition 34.03 ms) and none for legacy.

## Read the report

The SVG uses elapsed time from each connector's start. Snapshot END and connector close are distinct milestones. The comparison records the first application CDC event so early streaming is visible even when the online snapshot takes longer. The online snapshot can emit fewer snapshot rows because in-window CDC displaces matching keys.

Retained WAL is the logical slot's sampled LSN span: `pg_current_wal_lsn() - restart_lsn`. It is not the physical size of `pg_wal`. Raw JSONL also records the span from `confirmed_flush_lsn`, which measures a different frontier. Peaks are sampled about once per second, and containers share the VM and storage; a single paired run is not a capacity claim.
