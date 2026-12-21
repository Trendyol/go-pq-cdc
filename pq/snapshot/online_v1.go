package snapshot

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

const (
	onlineTimeout = 10 * time.Second
	onlineRowCap  = 1 << 20
	onlinePageCap = 4 << 20
)

// OnlineChunk contains the selected rows and the token shared by its LOW/HIGH markers.
type OnlineChunk struct {
	Schema, Table, Key, Token string
	Rows                      []*format.Snapshot
	Last                      bool
	upper, cursor             *int64
	tableDone                 bool
}

type onlineTable struct {
	schema, name, key string
	oid               uint32
	upper, cursor     *int64
	done              bool
}

type onlineTableCheckpoint struct {
	Cursor *int64 `json:"cursor"`
	Upper  *int64 `json:"upper"`
	Done   bool   `json:"done"`
}

func (t onlineTable) checkpointKey() string {
	return fmt.Sprintf("%q.%q:%d:%q", t.schema, t.name, t.oid, t.key)
}

type onlineSQLConn interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	TypeMap() *pgtype.Map
	Close(context.Context) error
}

// Online owns the SQL connection and keyset cursor for one slot session.
// Only the ordered replication processor uses it after OpenOnline.
type Online struct {
	conn        onlineSQLConn
	tables      []onlineTable
	slot, scope string
	controlOID  uint32
	confirmed   pq.LSN
	chunkSize   int64
	completed   bool
}

// OpenOnline admits the pre-provisioned scope after START_REPLICATION has acquired the slot.
func OpenOnline(ctx context.Context, cfg config.Config, source *pq.IdentifySystemResult) (_ *Online, err error) {
	ctx, cancel := context.WithTimeout(ctx, onlineTimeout)
	defer cancel()
	conn, err := pgx.Connect(ctx, cfg.DSN())
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = conn.Close(ctx)
		}
	}()
	conn.PgConn().Frontend().SetMaxBodyLen(2 * onlineRowCap)

	var version int
	var primary bool
	var timeline int32
	err = conn.QueryRow(ctx, `
		SELECT current_setting('server_version_num')::integer,
		       NOT pg_is_in_recovery() AND NOT current_setting('transaction_read_only')::boolean,
		       CASE WHEN NOT pg_is_in_recovery()
		       THEN ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int END
	`).Scan(&version, &primary, &timeline)
	if err != nil {
		return nil, fmt.Errorf("probe online snapshot primary: %w", err)
	}

	isSupportedPrimary := version >= 140000 && primary
	isSameSource := source != nil && timeline == source.Timeline && cfg.Database == source.Database
	if !isSupportedPrimary || !isSameSource {
		err = errors.New("online snapshot requires the same PostgreSQL 14+ writable primary for SQL and replication")
		return nil, err
	}

	// Control writes must reach local WAL without waiting for standby feedback.
	if _, err = conn.Exec(ctx, "SET synchronous_commit = local; SET default_transaction_isolation = 'read committed'"); err != nil {
		return nil, err
	}

	o := &Online{conn: conn, slot: cfg.Slot.Name, chunkSize: cfg.Snapshot.ChunkSize}
	if version >= 150000 {
		var schemaPublication bool
		err = conn.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM pg_publication_namespace n
				JOIN pg_publication p ON p.oid = n.pnpubid WHERE p.pubname = $1)`, cfg.Publication.Name).Scan(&schemaPublication)
		if err != nil {
			return nil, err
		}
		if schemaPublication {
			return nil, errors.New("online snapshot does not support schema-wide publications")
		}
	}
	if err = o.loadTables(ctx, cfg); err != nil {
		return nil, err
	}

	scope := sha256.New()
	fmt.Fprintf(scope, "%q/%d/%q/%q/%d", source.SystemID, source.Timeline, source.Database, cfg.Publication.Name, o.controlOID)
	o.scope = fmt.Sprintf("%x", scope.Sum(nil))
	if err = o.admit(ctx); err != nil {
		return nil, err
	}
	return o, nil
}

func (o *Online) loadTables(ctx context.Context, cfg config.Config) error {
	var explicit bool
	err := o.conn.QueryRow(ctx, `
		SELECT NOT puballtables AND pubinsert AND pubupdate AND pubdelete AND pubtruncate
		FROM pg_publication WHERE pubname = $1`, cfg.Publication.Name).Scan(&explicit)
	if err != nil {
		return fmt.Errorf("load online snapshot publication %q: %w", cfg.Publication.Name, err)
	}
	if !explicit {
		return errors.New("online snapshot requires a publication with explicit tables and all four operations")
	}
	// Schema publications, column lists, and row filters were added in PG15.
	// Compare actual membership with explicit membership on all supported versions.
	rows, err := o.conn.Query(ctx, `
		SELECT n.nspname, c.relname, c.oid,
		       pr.prrelid IS NOT NULL AND to_jsonb(pr)->>'prqual' IS NULL
		                            AND to_jsonb(pr)->>'prattrs' IS NULL,
		       c.relkind = 'r' AND c.relpersistence = 'p' AND NOT c.relispartition
		           AND NOT (c.relrowsecurity OR c.relforcerowsecurity)
		           AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE c.oid IN (i.inhparent, i.inhrelid))
		           AND NOT EXISTS (SELECT 1 FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attgenerated <> ''),
		       c.relreplident::text,
		       COALESCE((SELECT a.attname FROM pg_index i JOIN pg_attribute a
		                 ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
		                 WHERE i.indrelid = c.oid AND i.indisprimary AND i.indnkeyatts = 1
		                   AND a.atttypid IN (23, 20)), '')
		FROM pg_publication_tables pt
		JOIN pg_publication p ON p.pubname = pt.pubname
		JOIN pg_namespace n ON n.nspname = pt.schemaname
		JOIN pg_class c ON c.relnamespace = n.oid AND c.relname = pt.tablename
		LEFT JOIN pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid
		WHERE p.pubname = $1 ORDER BY n.nspname, c.relname`, cfg.Publication.Name)
	if err != nil {
		return err
	}
	defer rows.Close()
	selected := make(map[[2]string]bool, len(cfg.Snapshot.Tables))
	for _, t := range cfg.Snapshot.Tables {
		selected[[2]string{t.Schema, t.Name}] = true
	}
	heartbeatFound := !cfg.IsHeartbeatEnabled()
	for rows.Next() {
		var t onlineTable
		var fullPublication, ordinary bool
		var identity string
		if err := rows.Scan(&t.schema, &t.name, &t.oid, &fullPublication, &ordinary, &identity, &t.key); err != nil {
			return err
		}
		if !fullPublication {
			return fmt.Errorf("online snapshot requires an explicit whole-table publication entry for %s.%s", t.schema, t.name)
		}
		id := [2]string{t.schema, t.name}
		if t.schema == "public" && t.name == "cdc_online_snapshot" {
			if !ordinary || selected[id] {
				return errors.New("online snapshot requires a dedicated ordinary control table, excluded from the scan")
			}
			o.controlOID = t.oid
			continue
		}
		if cfg.IsHeartbeatEnabled() && t.schema == cfg.Heartbeat.Table.Schema && t.name == cfg.Heartbeat.Table.Name {
			if selected[id] {
				return errors.New("online snapshot cannot scan the heartbeat table")
			}
			heartbeatFound = true
			continue
		}
		if len(cfg.Snapshot.Tables) != 0 && !selected[id] {
			continue
		}
		if !ordinary || identity != "f" || t.key == "" {
			return fmt.Errorf("online snapshot table %s.%s must be an ordinary logged table with a single integer primary key and REPLICA IDENTITY FULL", t.schema, t.name)
		}
		o.tables = append(o.tables, t)
		delete(selected, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if o.controlOID == 0 || len(o.tables) == 0 || len(selected) != 0 {
		return errors.New("online snapshot publication must contain the control table and all selected application tables")
	}
	if !heartbeatFound {
		return errors.New("online snapshot publication is missing its configured heartbeat table")
	}
	return nil
}

func (o *Online) admit(ctx context.Context) error {
	var storedScope, confirmed string
	var checkpoints map[string]onlineTableCheckpoint
	var atInitial bool
	err := o.conn.QueryRow(ctx, `
		SELECT c.scope, c.completed, c.initial_lsn = s.confirmed_flush_lsn, s.confirmed_flush_lsn::text,
		       c.table_checkpoints
		FROM public.cdc_online_snapshot c
		JOIN pg_replication_slots s ON s.slot_name = c.slot_name
		WHERE c.slot_name = $1 AND s.active AND NOT s.temporary
		  AND s.slot_type = 'logical' AND s.plugin = 'pgoutput' AND s.database = current_database()
		  AND COALESCE(s.wal_status, '') NOT IN ('', 'lost')
		  AND COALESCE((to_jsonb(s)->>'failover')::boolean, false) = false`,
		o.slot).Scan(&storedScope, &o.completed, &atInitial, &confirmed, &checkpoints)
	if err != nil {
		return fmt.Errorf("validate active online slot and provisioned control row: %w", err)
	}

	o.confirmed, err = pq.ParseLSN(confirmed)
	if err != nil {
		return fmt.Errorf("parse online slot confirmed LSN: %w", err)
	}
	if storedScope == o.scope {
		if err := o.restoreTableCheckpoints(checkpoints); err != nil {
			return err
		}
		if !o.completed || len(o.tables) == 0 {
			return nil
		}
		// A completed scan can reopen when the selected set includes a new table.
	} else if storedScope != "" || o.completed || !atInitial || len(checkpoints) != 0 {
		return errors.New("online snapshot requires the original source scope or a dedicated slot at its unused initial LSN")
	}
	tag, err := o.conn.Exec(ctx, `UPDATE public.cdc_online_snapshot
		SET scope = $1, completed = false, phase = '', token = ''
		WHERE slot_name = $2 AND scope = $3`, o.scope, o.slot, storedScope)
	if err := onlineUpdated(tag, err); err != nil {
		return err
	}
	o.completed = false
	return nil
}

func (o *Online) restoreTableCheckpoints(checkpoints map[string]onlineTableCheckpoint) error {
	if checkpoints == nil {
		return errors.New("invalid online snapshot table checkpoints")
	}
	remaining := make([]onlineTable, 0, len(o.tables))
	for _, t := range o.tables {
		if checkpoint, ok := checkpoints[t.checkpointKey()]; ok {
			if checkpoint.Done {
				continue
			}
			if checkpoint.Cursor == nil || checkpoint.Upper == nil || *checkpoint.Cursor >= *checkpoint.Upper {
				return fmt.Errorf("invalid online snapshot checkpoint cursor for %s.%s", t.schema, t.name)
			}
			t.cursor, t.upper = checkpoint.Cursor, checkpoint.Upper
		}
		remaining = append(remaining, t)
	}
	if len(remaining) == 0 && !o.completed {
		// The selection shrank after an interrupted scan. Keep one completed
		// table as an empty window so the listener can still acknowledge END.
		t := o.tables[len(o.tables)-1]
		t.done = true
		remaining = append(remaining, t)
	}
	o.tables = remaining
	return nil
}

func (o *Online) Completed() bool                 { return o.completed }
func (o *Online) ControlOID() uint32              { return o.controlOID }
func (o *Online) ConfirmedLSN() pq.LSN            { return o.confirmed }
func (o *Online) Close(ctx context.Context) error { return o.conn.Close(ctx) }

// BeginChunk commits LOW without taking a write-blocking lock on the source table.
func (o *Online) BeginChunk(ctx context.Context) (*OnlineChunk, error) {
	if len(o.tables) == 0 {
		return nil, errors.New("online snapshot exhausted without final high")
	}

	ctx, cancel := context.WithTimeout(ctx, onlineTimeout)
	defer cancel()
	t := o.tables[0]

	chunk := &OnlineChunk{Schema: t.schema, Table: t.name, Key: t.key, Token: rand.Text()}
	tag, err := o.conn.Exec(ctx, `UPDATE public.cdc_online_snapshot SET token = $1, phase = 'low'
		WHERE slot_name = $2 AND scope = $3 AND NOT completed`, chunk.Token, o.slot, o.scope)
	if err := onlineUpdated(tag, err); err != nil {
		return nil, fmt.Errorf("write online snapshot low: %w", err)
	}
	return chunk, nil
}

// ReadChunk reads a fresh page after LOW and writes HIGH. Progress is staged
// on the chunk until the reader observes HIGH and acknowledges delivery.
func (o *Online) ReadChunk(ctx context.Context, chunk *OnlineChunk) error {
	ctx, cancel := context.WithTimeout(ctx, onlineTimeout)
	defer cancel()
	t := &o.tables[0]
	table := pgx.Identifier{t.schema, t.name}.Sanitize()
	key := pgx.Identifier{t.key}.Sanitize()
	upper := t.upper
	if !t.done && upper == nil {
		if err := o.conn.QueryRow(ctx, "SELECT max("+key+")::bigint FROM "+table).Scan(&upper); err != nil {
			return fmt.Errorf("find online snapshot upper key: %w", err)
		}
	}
	last, done, err := o.readPage(ctx, chunk, table, key, upper, t.cursor)
	if err != nil {
		return err
	}
	tag, err := o.conn.Exec(ctx, `UPDATE public.cdc_online_snapshot SET phase = 'high'
		WHERE slot_name = $1 AND scope = $2 AND token = $3 AND phase = 'low' AND NOT completed`, o.slot, o.scope, chunk.Token)
	if err := onlineUpdated(tag, err); err != nil {
		return fmt.Errorf("write online snapshot high: %w", err)
	}
	chunk.upper, chunk.cursor, chunk.tableDone = upper, last, done
	chunk.Last = done && len(o.tables) == 1
	return nil
}

func (o *Online) readPage(ctx context.Context, c *OnlineChunk, table, key string, upper, cursor *int64) (*int64, bool, error) {
	if upper == nil {
		return nil, true, nil
	}
	query := "SELECT * FROM ONLY " + table + " WHERE " + key + " <= $1"
	args := []any{pgx.QueryResultFormats{pgx.TextFormatCode}, *upper, o.chunkSize}
	if cursor != nil {
		query += " AND " + key + " > $3"
		args = append(args, *cursor)
	}
	query += " ORDER BY " + key + " LIMIT $2"
	rows, err := o.conn.Query(ctx, query, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	at := time.Now().UTC()
	var last *int64
	var used int
	truncated := false
	for rows.Next() {
		var size int
		raw := rows.RawValues()
		for _, v := range raw {
			size += len(v)
		}
		if size > onlineRowCap {
			return nil, false, fmt.Errorf("online snapshot row in %s exceeds %d bytes", table, onlineRowCap)
		}
		if used+size > onlinePageCap {
			truncated = true
			break
		}
		used += size
		data := make(map[string]any, len(fields))
		for i, field := range fields {
			var value any
			if raw[i] != nil {
				decoder := TypeDecoder{oid: field.DataTypeOID}
				value, err = decoder.Decode(o.conn.TypeMap(), raw[i])
				if err != nil {
					return nil, false, fmt.Errorf("decode online snapshot column %s: %w", field.Name, err)
				}
			}
			data[field.Name] = value
		}
		var id int64
		switch v := data[c.Key].(type) {
		case int32:
			id = int64(v)
		case int64:
			id = v
		default:
			return nil, false, fmt.Errorf("online snapshot key %s decoded as %T", c.Key, v)
		}
		last = &id
		c.Rows = append(c.Rows, &format.Snapshot{
			EventType: format.SnapshotEventTypeData, Schema: c.Schema, Table: c.Table, Data: data, ServerTime: at,
		})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	done := !truncated && (int64(len(c.Rows)) < o.chunkSize || last != nil && *last == *upper)
	return last, done, nil
}

// SaveCheckpoint records only the next scan position. Call it after the listener
// acknowledges HIGH's rows (and final END).
func (o *Online) SaveCheckpoint(ctx context.Context, c *OnlineChunk) error {
	ctx, cancel := context.WithTimeout(ctx, onlineTimeout)
	defer cancel()
	t := &o.tables[0]
	checkpoint := onlineTableCheckpoint{Done: c.tableDone}
	if !c.tableDone {
		checkpoint.Cursor, checkpoint.Upper = c.cursor, c.upper
	}
	payload, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	tag, err := o.conn.Exec(ctx, `UPDATE public.cdc_online_snapshot
		SET table_checkpoints = jsonb_set(table_checkpoints, ARRAY[$4::text], $5::jsonb),
		    completed = $6, phase = CASE WHEN $6 THEN 'complete' ELSE phase END
		WHERE slot_name = $1 AND scope = $2 AND token = $3 AND NOT completed AND phase = 'high'`,
		o.slot, o.scope, c.Token, t.checkpointKey(), payload, c.Last)
	if err := onlineUpdated(tag, err); err != nil {
		return fmt.Errorf("save online snapshot checkpoint: %w", err)
	}
	if c.tableDone {
		o.tables = o.tables[1:]
	} else {
		t.cursor, t.upper = c.cursor, c.upper
	}
	o.completed = c.Last
	return nil
}

func onlineUpdated(tag pgconn.CommandTag, err error) error {
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errors.New("online snapshot control row is missing or changed")
	}
	return nil
}
