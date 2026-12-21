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
  completed boolean NOT NULL DEFAULT false,
  table_checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE PUBLICATION app_cdc FOR TABLE public.items, public.cdc_online_snapshot
  WITH (publish = 'insert, update, delete, truncate');

SELECT pg_create_logical_replication_slot('app_cdc', 'pgoutput');
INSERT INTO public.cdc_online_snapshot (slot_name, initial_lsn)
SELECT slot_name, confirmed_flush_lsn
FROM pg_replication_slots WHERE slot_name = 'app_cdc';
```

The connector role needs `LOGIN`, `REPLICATION`, database `CONNECT`, schema `USAGE`, `SELECT` on the scanned tables, and `SELECT` and `UPDATE` on `public.cdc_online_snapshot`. Snapshot reads do not take a lock that blocks application writes. If heartbeat is configured, provision its table and include it in the publication as usual.

Scanned tables must be ordinary logged tables with a single `integer` or `bigint` primary key and `REPLICA IDENTITY FULL`. Do not use row filters, column lists, RLS on the scanned tables, inheritance/partitioning, or generated columns. Keep the source, publication, and table definitions fixed while the connector runs. To add tables, stop the connector, add the tables to the same publication and to `snapshot.tables` if it is explicit, then restart with the same slot. The connector skips completed tables, resumes unfinished tables at their own cursors, and scans new tables from the beginning. This works even if the previous scan was complete. Do not reuse a checkpoint for a table whose CDC coverage was interrupted. The control and heartbeat tables are not scanned. `resnapshot`, automatic slot creation, and failover slots are not supported in this strategy.

### Listener contract

`WaitUntilReady` means the replication connection is active; a durably acknowledged `Snapshot END` marks completion. During bootstrap, acknowledge every delivered event, including snapshot and relation events, after handling it durably. The snapshot runner waits for each ACK; snapshot ACKs do not independently advance the slot, and bootstrap WAL feedback advances only at fully handled transaction boundaries. After handoff, the regular CDC listener and ACK behavior apply. The internal completion write is hidden and does not acknowledge application events.

For each chunk, the connector writes LOW and reads WAL through LOW. After the visibility check, it runs a fresh `READ COMMITTED` query on the same primary, writes HIGH, and sends LOW feedback without waiting for PostgreSQL to confirm it. Before confirming any bootstrap transaction, it uses the primary visibility probe to check that a fresh SQL read can see the commit. This check is mandatory and stops bootstrap on error or timeout. It uses `visibilityGuard.timeout` and `visibilityGuard.pollInterval` (defaults: 10 s and 5 ms). The optional CDC guard policy, including replicas and fail-open behavior, applies only after the snapshot. At HIGH, the connector emits only snapshot rows whose keys were untouched between LOW and HIGH.

Do not configure the connector as a synchronous standby required for application commits. PostgreSQL may wait for feedback before making a transaction visible, while the bootstrap waits for visibility before confirming it. Periodic status updates follow `statusUpdateInterval` during bootstrap and report only the safe position, including while the reader is waiting.
For a nonzero `wal_sender_timeout`, the visibility timeout must be less than half that value, and the status update interval should be shorter than the sender timeout.

The online session disables pgoutput transaction streaming. During bootstrap there is no separate WAL queue and each WAL frame is capped at 1 MiB. Snapshot pages retain at most 4 MiB of raw row data, with a 1 MiB per-row cap. An oversized frame or row stops bootstrap without acknowledging past it. A listener that stalls stops progress and can cause PostgreSQL to retain more WAL; during bootstrap the listener receives a context deadline and must honor cancellation.

After the listener acknowledges all rows emitted at HIGH (and `Snapshot END` for the last chunk), the connector saves that table's cursor or marks the table complete. It then sends immediate slot feedback without waiting for PostgreSQL to confirm it. LOW also sends immediate feedback after the chunk read and the HIGH marker write. Neither send depends on periodic feedback. The checkpoints do not store a WAL position.

After a connector crash, each unfinished table resumes at its own saved cursor and WAL resumes at the slot's confirmed position. A crash before the cursor save can repeat a chunk. If PostgreSQL has not processed the feedback when a connector crashes, CDC can replay even for a chunk whose cursor was saved. If PostgreSQL itself crashes, the slot can return to an earlier position, even after it reported confirmation. The cursor does not prevent that WAL from replaying.

Do not reset the destination on `Snapshot BEGIN`. A sink that cannot tolerate replayed older values needs durable deduplication or version checks. If the slot loses required WAL, recovery requires an explicit new bootstrap rather than silently skipping to a newer LSN.
