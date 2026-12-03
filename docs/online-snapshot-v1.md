# Online initial snapshot

Set `snapshot.strategy: online` to stream committed CDC events while taking an initial snapshot. Omitting `strategy` keeps the offline behavior. The snapshot runner reads the `pgoutput` connection until final HIGH, then hands that same connection to the regular CDC reader without reconnecting or reading ahead.

```yaml
publication:
  name: app_cdc
  createIfNotExists: false
slot:
  name: app_cdc
  createIfNotExists: false
snapshot:
  enabled: true
  mode: initial
  strategy: online
  chunkSize: 1000
```

### Provisioning

On the PostgreSQL 14+ primary, have the DBA create a dedicated publication and a fresh persistent slot. Do not start another consumer on this slot or reuse it after dropping and recreating it. Run the following separately from any application transaction, replacing `public.items` with your source table(s):

```sql
ALTER TABLE public.items REPLICA IDENTITY FULL;

CREATE TABLE public.cdc_online_snapshot (
  slot_name text PRIMARY KEY,
  initial_lsn pg_lsn NOT NULL,
  scope text NOT NULL DEFAULT '',
  token text NOT NULL DEFAULT '',
  phase text NOT NULL DEFAULT '',
  completed boolean NOT NULL DEFAULT false
);

CREATE PUBLICATION app_cdc FOR TABLE public.items, public.cdc_online_snapshot
  WITH (publish = 'insert, update, delete, truncate');

SELECT pg_create_logical_replication_slot('app_cdc', 'pgoutput');
INSERT INTO public.cdc_online_snapshot (slot_name, initial_lsn)
SELECT slot_name, confirmed_flush_lsn
FROM pg_replication_slots WHERE slot_name = 'app_cdc';
```

The connector role needs `LOGIN`, `REPLICATION`, database `CONNECT`, schema `USAGE`, `SELECT` on the scanned tables, and `SELECT` and `UPDATE` on `public.cdc_online_snapshot`. PostgreSQL also requires table-level `UPDATE`, `DELETE`, or `TRUNCATE` privilege to take the `SHARE` lock on a scanned table (see [LOCK](https://www.postgresql.org/docs/14/sql-lock.html)); the connector does not modify application rows. If heartbeat is configured, provision its table and include it in the publication as usual.

Scanned tables must be ordinary logged tables with a single `integer` or `bigint` primary key and `REPLICA IDENTITY FULL`. Do not use row filters, column lists, RLS on the scanned tables, inheritance/partitioning, or generated columns. Keep the source, publication, and table definitions fixed during bootstrap. The control and heartbeat tables are not scanned. `resnapshot`, automatic slot creation, and failover slots are not supported in this strategy.

### Listener contract

`WaitUntilReady` means the replication connection is active; a durably acknowledged `Snapshot END` marks completion. During bootstrap, acknowledge every delivered event, including snapshot and relation events, after handling it durably. The snapshot runner waits for each ACK; snapshot ACKs do not independently advance the slot, and bootstrap WAL feedback advances only at fully handled transaction boundaries. After handoff, the regular CDC listener and ACK behavior apply. The internal completion write is hidden and does not acknowledge application events.

Each chunk uses a short `SHARE NOWAIT` lock in the LOW marker transaction to ensure earlier writes are visible to the chunk's fresh read. The lock is released before scanning. The snapshot retries on lock contention while CDC continues; a continuously busy table can delay completion. At HIGH, the connector emits only snapshot rows whose keys were untouched between LOW and HIGH. The optional `visibilityGuard` applies only after the snapshot.

The online session disables pgoutput transaction streaming. During bootstrap there is no separate WAL queue and each WAL frame is capped at 1 MiB. Snapshot pages retain at most 4 MiB of raw row data, with a 1 MiB per-row cap. An oversized frame or row stops bootstrap without acknowledging past it. A listener that stalls stops progress and can cause PostgreSQL to retain more WAL; during bootstrap the listener receives a context deadline and must honor cancellation.

An interrupted bootstrap restarts the scan from the beginning and WAL from the same slot's confirmed position. Once completion is durable, subsequent starts skip the scan. Both WAL and snapshot events can replay. Do not reset the destination on `Snapshot BEGIN`. A sink that cannot tolerate replayed older values needs its own durable deduplication or version checks. If the slot loses required WAL, recovery requires an explicit new bootstrap rather than silently skipping to a newer LSN.
