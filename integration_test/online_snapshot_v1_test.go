package integration

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	cdc "github.com/Trendyol/go-pq-cdc"
	"github.com/Trendyol/go-pq-cdc/config"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/Trendyol/go-pq-cdc/pq/replication"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

const onlineV1ControlTable = "cdc_online_snapshot"

type onlineV1Fixture struct {
	db          *pgxpool.Pool
	cfg         config.Config
	int4Table   string
	int8Table   string
	initialLSN  pq.LSN
	publication string
	slot        string
}

type onlineV1Event struct {
	kind  string
	table string
	id    int64
	lsn   pq.LSN
}

func TestOnlineSnapshotV1HandoffAndCompletedRestart(t *testing.T) {
	ctx := context.Background()
	f := newOnlineV1Fixture(t, ctx, "handoff")
	f.cfg.VisibilityGuard.Enabled = true
	f.cfg.VisibilityGuard.Timeout = time.Second
	f.cfg.StatusUpdateInterval = new(100 * time.Millisecond)
	roleInDB := pgx.Identifier{f.cfg.Username}.Sanitize() + " IN DATABASE " +
		pgx.Identifier{f.cfg.Database}.Sanitize()
	_, err := f.db.Exec(ctx, "ALTER ROLE "+roleInDB+" SET wal_sender_timeout = '3s'")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := f.db.Exec(context.Background(), "ALTER ROLE "+roleInDB+" RESET wal_sender_timeout")
		require.NoError(t, err)
	})
	releaseHigh := holdOnlineV1High(t, ctx, f)
	defer releaseHigh()
	writer, err := f.db.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = writer.Rollback(ctx) }()
	_, err = writer.Exec(ctx, "LOCK TABLE public."+f.int4Table+" IN ROW EXCLUSIVE MODE")
	require.NoError(t, err)

	events := make(chan onlineV1Event, 64)
	handlerErr := make(chan error, 8)
	releaseEnd := make(chan struct{})
	postHighAck := make(chan func() error, 1)
	var beginPID, endPID int32
	var replicationQuery string

	handler := func(lCtx *replication.ListenerContext) {
		switch msg := lCtx.Message.(type) {
		case *format.Snapshot:
			switch msg.EventType {
			case format.SnapshotEventTypeBegin:
				pid, query, err := onlineV1ReplicationSession(lCtx.Context, f.db, f.slot)
				if err != nil {
					handlerErr <- err
					break
				}
				beginPID, replicationQuery = pid, query
				events <- onlineV1Event{kind: "snapshot_begin", lsn: msg.LSN}
			case format.SnapshotEventTypeData:
				id, err := onlineV1Integer(msg.Data["id"])
				if err != nil {
					handlerErr <- err
					break
				}
				events <- onlineV1Event{kind: "snapshot_data", table: msg.Table, id: id, lsn: msg.LSN}
			case format.SnapshotEventTypeEnd:
				pid, _, err := onlineV1ReplicationSession(lCtx.Context, f.db, f.slot)
				if err != nil {
					handlerErr <- err
					break
				}
				endPID = pid
				events <- onlineV1Event{kind: "snapshot_end", lsn: msg.LSN}
				select {
				case <-releaseEnd:
				case <-lCtx.Context.Done():
				}
			}
		case *format.Relation:
			if msg.Name == onlineV1ControlTable {
				handlerErr <- errors.New("online snapshot exposed a control relation")
			}
			if msg.Namespace == "public" && (msg.Name == f.int4Table || msg.Name == f.int8Table) {
				events <- onlineV1Event{kind: "relation", table: msg.Name}
			}
		case *format.Insert:
			if msg.TableNamespace == "public" && (msg.TableName == f.int4Table || msg.TableName == f.int8Table) {
				id, err := onlineV1Integer(msg.Decoded["id"])
				if err != nil {
					handlerErr <- err
					break
				}
				events <- onlineV1Event{kind: "insert", table: msg.TableName, id: id, lsn: lCtx.CommitLSN}
				if msg.TableName == f.int8Table && id == 10_000_000_001 {
					postHighAck <- lCtx.Ack
					return
				}
			}
		case *format.Update:
			if msg.TableName == onlineV1ControlTable {
				handlerErr <- errors.New("online snapshot exposed a control row")
			}
			if msg.TableName == f.int4Table {
				id, err := onlineV1Integer(msg.NewDecoded["id"])
				if err != nil {
					handlerErr <- err
					break
				}
				if body, ok := msg.NewDecoded["body"].(string); !ok || len(body) != 8192 {
					handlerErr <- errors.New("overlapping UPDATE lost an unchanged TOAST value")
				}
				events <- onlineV1Event{kind: "update", table: msg.TableName, id: id, lsn: msg.LSN}
			}
		}
		if err := lCtx.Ack(); err != nil {
			handlerErr <- fmt.Errorf("ack %T: %w", lCtx.Message, err)
		}
	}

	connector, startDone := startOnlineV1Connector(t, ctx, f.cfg, handler)
	require.Equal(t, 2, connector.GetConfig().Slot.ProtoVersion, "online strategy keeps protocol 2 as the config default")

	require.Eventually(t, func() bool {
		var pending bool
		err := f.db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory'
			AND classid = 0 AND objid = 970602 AND NOT granted)`).Scan(&pending)
		return err == nil && pending
	}, 5*time.Second, 25*time.Millisecond, "a writer lock must not prevent the chunk from reaching HIGH")
	require.NoError(t, writer.Rollback(ctx))
	_, err = f.db.Exec(ctx, fmt.Sprintf("UPDATE public.%s SET payload = 'overlap' WHERE id = 1", f.int4Table))
	require.NoError(t, err)
	releaseHigh()

	var ordered []onlineV1Event
	for {
		ev := nextOnlineV1Event(t, events, handlerErr, 15*time.Second)
		ordered = append(ordered, ev)
		if ev.kind == "snapshot_end" {
			break
		}
	}

	require.NotZero(t, beginPID)
	require.Equal(t, beginPID, endPID, "snapshot-to-CDC handoff must retain one replication backend")
	require.Contains(t, replicationQuery, "proto_version '2'")
	require.Contains(t, replicationQuery, "streaming 'false'", "online mode must disable protocol-2 transaction streaming")
	require.NotContains(t, replicationQuery, "streaming 'true'")

	beginAt := onlineV1EventIndex(ordered, func(ev onlineV1Event) bool { return ev.kind == "snapshot_begin" })
	endAt := onlineV1EventIndex(ordered, func(ev onlineV1Event) bool { return ev.kind == "snapshot_end" })
	relationAt := onlineV1EventIndex(ordered, func(ev onlineV1Event) bool {
		return ev.kind == "relation" && ev.table == f.int4Table
	})
	overlapAt := onlineV1EventIndex(ordered, func(ev onlineV1Event) bool {
		return ev.kind == "update" && ev.table == f.int4Table && ev.id == 1
	})
	require.Equal(t, 0, beginAt, "BEGIN must be the first public online-snapshot event")
	require.Greater(t, endAt, beginAt)
	require.Greater(t, relationAt, beginAt)
	require.Greater(t, overlapAt, relationAt, "ordinary relation metadata must precede its committed row")
	require.Less(t, overlapAt, endAt, "the deterministic in-window commit must be handled before END")
	requireOnlineV1SnapshotRow(t, ordered, f.int4Table, 2, beginAt, endAt)
	requireOnlineV1SnapshotRow(t, ordered, f.int8Table, 10_000_000_000, beginAt, endAt)
	require.Equal(t, -1, onlineV1EventIndex(ordered, func(ev onlineV1Event) bool {
		return ev.kind == "snapshot_data" && ev.table == f.int4Table && ev.id == 1
	}), "a key committed inside the window must not also be emitted as snapshot DATA")

	endLSN := ordered[endAt].lsn
	require.NotZero(t, endLSN)
	require.False(t, onlineV1Completed(t, ctx, f.db, f.slot), "END is not complete before its ACK")
	_, err = f.db.Exec(ctx,
		fmt.Sprintf("INSERT INTO public.%s(id, payload) VALUES (10000000001, 'after-high')", f.int8Table))
	require.NoError(t, err)

	select {
	case ev := <-events:
		t.Fatalf("event crossed the unacknowledged END barrier: %+v", ev)
	case err := <-handlerErr:
		require.NoError(t, err)
	case <-time.After(750 * time.Millisecond):
	}

	var blockedLSN pq.LSN
	require.Never(t, func() bool {
		var err error
		blockedLSN, err = onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err != nil || blockedLSN >= endLSN
	}, 3500*time.Millisecond, 100*time.Millisecond,
		"actual confirmed_flush_lsn must remain below final HIGH while END is blocked")
	t.Logf("blocked confirmed_flush_lsn=%s final_high=%s", blockedLSN, endLSN)
	pid, _, err := onlineV1ReplicationSession(ctx, f.db, f.slot)
	require.NoError(t, err)
	require.Equal(t, beginPID, pid, "periodic feedback keeps the reader alive while END awaits its ACK")

	close(releaseEnd)
	postHigh := nextOnlineV1EventMatching(t, events, handlerErr, 15*time.Second, func(ev onlineV1Event) bool {
		return ev.kind == "insert" && ev.table == f.int8Table && ev.id == 10_000_000_001
	})
	require.GreaterOrEqual(t, postHigh.lsn, endLSN)
	require.Eventually(t, func() bool {
		return onlineV1Completed(t, ctx, f.db, f.slot)
	}, 5*time.Second, 100*time.Millisecond)
	require.Eventually(t, func() bool {
		confirmed, err := onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err == nil && confirmed >= endLSN
	}, 5*time.Second, 100*time.Millisecond, "END ACK must permit final HIGH feedback")
	require.Never(t, func() bool {
		confirmed, err := onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err != nil || confirmed >= postHigh.lsn
	}, 900*time.Millisecond, 100*time.Millisecond, "the completion control write must not acknowledge pending CDC")
	select {
	case ack := <-postHighAck:
		require.NoError(t, ack())
	case <-time.After(5 * time.Second):
		t.Fatal("post-HIGH CDC ACK not available")
	}
	var idleLSNText string
	require.NoError(t, f.db.QueryRow(ctx,
		"SELECT pg_logical_emit_message(false, 'online_test', 'idle feedback')::text").Scan(&idleLSNText))
	idleLSN, err := pq.ParseLSN(idleLSNText)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		confirmed, err := onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err == nil && confirmed >= idleLSN
	}, 5*time.Second, 100*time.Millisecond, "hidden control writes must not pin idle feedback after a durable application ACK")
	select {
	case err := <-handlerErr:
		require.NoError(t, err)
	default:
	}

	stopOnlineV1Connector(t, connector, startDone)
	require.Eventually(t, func() bool {
		active, err := onlineV1SlotActive(ctx, f.db, f.slot)
		return err == nil && !active
	}, 5*time.Second, 100*time.Millisecond)

	restartSnapshots := make(chan format.SnapshotEventType, 4)
	restartInsert := make(chan int64, 4)
	restartErr := make(chan error, 4)
	restartHandler := func(lCtx *replication.ListenerContext) {
		switch msg := lCtx.Message.(type) {
		case *format.Snapshot:
			restartSnapshots <- msg.EventType
		case *format.Insert:
			if msg.TableName == f.int4Table {
				id, err := onlineV1Integer(msg.Decoded["id"])
				if err != nil {
					restartErr <- err
				} else {
					restartInsert <- id
				}
			}
		}
		if err := lCtx.Ack(); err != nil {
			restartErr <- err
		}
	}
	restarted, restartedDone := startOnlineV1Connector(t, ctx, f.cfg, restartHandler)
	_, err = f.db.Exec(ctx, fmt.Sprintf("INSERT INTO public.%s(id, payload) VALUES (4, 'restart-cdc')", f.int4Table))
	require.NoError(t, err)
	select {
	case typ := <-restartSnapshots:
		t.Fatalf("completed online snapshot restarted with %s", typ)
	case err := <-restartErr:
		require.NoError(t, err)
	case id := <-restartInsert:
		require.EqualValues(t, 4, id)
	case <-time.After(10 * time.Second):
		t.Fatal("completed restart did not resume CDC")
	}
	stopOnlineV1Connector(t, restarted, restartedDone)
}

func TestOnlineSnapshotV1BackfillsNewTableAfterCompletion(t *testing.T) {
	ctx := t.Context()
	f := newOnlineV1Fixture(t, ctx, "add_table")
	// Start with only the int8 table selected. The newly selected int4 table
	// sorts before it, so resuming at a single global cursor would skip it.
	initial := f.cfg
	initial.Snapshot.Tables = f.cfg.Snapshot.Tables[1:]
	initial.Publication.Tables = f.cfg.Publication.Tables[1:]
	_, err := f.db.Exec(ctx, "ALTER PUBLICATION "+f.publication+" DROP TABLE public."+f.int4Table)
	require.NoError(t, err)
	scan := func(cfg config.Config) []string {
		t.Helper()
		events := make(chan *format.Snapshot, 16)
		connector, done := startOnlineV1Connector(t, ctx, cfg, func(l *replication.ListenerContext) {
			if err := l.Ack(); err != nil {
				return
			}
			if event, ok := l.Message.(*format.Snapshot); ok {
				events <- event
			}
		})
		deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		var tables []string
		for {
			select {
			case event := <-events:
				switch event.EventType {
				case format.SnapshotEventTypeData:
					tables = append(tables, event.Table)
				case format.SnapshotEventTypeEnd:
					require.Eventually(t, func() bool {
						return onlineV1Completed(t, ctx, f.db, f.slot)
					}, 5*time.Second, 25*time.Millisecond)
					stopOnlineV1Connector(t, connector, done)
					return tables
				}
			case <-deadline.Done():
				t.Fatal("snapshot did not finish")
			}
		}
	}
	require.Equal(t, []string{f.int8Table}, scan(initial))
	_, err = f.db.Exec(ctx, "ALTER PUBLICATION "+f.publication+" ADD TABLE public."+f.int4Table)
	require.NoError(t, err)
	require.Equal(t, []string{f.int4Table, f.int4Table}, scan(f.cfg))
}

func TestOnlineSnapshotV1WaitsForPreLowCommitVisibility(t *testing.T) {
	ctx := t.Context()
	f := newOnlineV1Fixture(t, ctx, "visibility")
	_, err := f.db.Exec(ctx, "ALTER SYSTEM SET synchronous_standby_names = 'online_test_absent'")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := f.db.Exec(context.Background(), "ALTER SYSTEM RESET synchronous_standby_names")
		require.NoError(t, err)
		_, err = f.db.Exec(context.Background(), "SELECT pg_reload_conf()")
		require.NoError(t, err)
	})
	_, err = f.db.Exec(ctx, "SELECT pg_reload_conf()")
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		var names string
		err := f.db.QueryRow(ctx, "SHOW synchronous_standby_names").Scan(&names)
		return err == nil && names == "online_test_absent"
	}, 5*time.Second, 25*time.Millisecond)

	writer, err := f.db.Acquire(ctx)
	require.NoError(t, err)
	defer writer.Release()
	pid := writer.Conn().PgConn().PID()
	tx, err := writer.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SET LOCAL synchronous_commit = on")
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "UPDATE public."+f.int4Table+" SET payload = 'visible' WHERE id = 1")
	require.NoError(t, err)
	commitDone := make(chan struct{})
	go func() {
		defer close(commitDone)
		_ = tx.Commit(ctx) // The test releases the synchronous wait below.
	}()
	defer func() {
		_, _ = f.db.Exec(context.Background(), "SELECT pg_cancel_backend($1)", pid)
		<-commitDone
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := f.db.QueryRow(ctx, "SELECT COALESCE(wait_event = 'SyncRep', false) FROM pg_stat_activity WHERE pid = $1", pid).
			Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 25*time.Millisecond, "writer must flush its commit to WAL before it becomes visible")

	f.cfg.StatusUpdateInterval = new(time.Duration)
	updates := make(chan pq.LSN, 1)
	snapshotValues := make(chan any, 1)
	c, stopped := startOnlineV1Connector(t, ctx, f.cfg, func(l *replication.ListenerContext) {
		if err := l.Ack(); err != nil {
			return
		}
		switch m := l.Message.(type) {
		case *format.Update:
			if m.TableName == f.int4Table {
				updates <- l.CommitLSN
			}
		case *format.Snapshot:
			if m.Table == f.int4Table && m.Data["id"] == int32(1) {
				snapshotValues <- m.Data["payload"]
			}
		}
	})
	var commitLSN pq.LSN
	select {
	case commitLSN = <-updates:
	case <-time.After(3 * time.Second):
		t.Fatal("listener did not receive the pre-LOW WAL update")
	}
	require.Never(t, func() bool {
		var phase string
		err := f.db.QueryRow(ctx, "SELECT phase FROM public.cdc_online_snapshot WHERE slot_name = $1", f.slot).Scan(&phase)
		confirmed, flushErr := onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err != nil || flushErr != nil || phase != "low" || confirmed >= commitLSN
	}, 500*time.Millisecond, 25*time.Millisecond, "neither the chunk nor feedback can pass an invisible transaction")
	// Cancellation releases SyncRep, but the transaction is already committed.
	_, err = f.db.Exec(ctx, "SELECT pg_cancel_backend($1)", pid)
	require.NoError(t, err)
	select {
	case value := <-snapshotValues:
		require.Equal(t, "visible", value)
	case <-time.After(5 * time.Second):
		t.Fatal("snapshot did not resume after the transaction became visible")
	}
	require.Eventually(t, func() bool {
		confirmed, err := onlineV1ConfirmedLSN(ctx, f.db, f.slot)
		return err == nil && confirmed > commitLSN
	}, 5*time.Second, 25*time.Millisecond, "marker feedback must advance the slot even without periodic feedback")
	stopOnlineV1Connector(t, c, stopped)
}

// Pause the first HIGH before its commit, after the chunk has already been
// read. Application writes on a separate connection do not touch the blocker.
func holdOnlineV1High(t *testing.T, ctx context.Context, f *onlineV1Fixture) func() {
	t.Helper()
	_, err := f.db.Exec(ctx, fmt.Sprintf(`
		CREATE FUNCTION public.online_v1_wait_high() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(970602);
			RETURN NEW;
		END $$;
		CREATE TRIGGER online_v1_wait_high BEFORE UPDATE ON public.cdc_online_snapshot
		FOR EACH ROW WHEN (NEW.slot_name = '%s' AND NEW.phase = 'high')
		EXECUTE FUNCTION public.online_v1_wait_high()`, f.slot))
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = f.db.Exec(context.Background(), `DROP TRIGGER online_v1_wait_high ON public.cdc_online_snapshot;
			DROP FUNCTION public.online_v1_wait_high()`)
	})
	lock, err := f.db.Acquire(ctx)
	require.NoError(t, err)
	_, err = lock.Exec(ctx, "SELECT pg_advisory_lock(970602)")
	require.NoError(t, err)
	var once sync.Once
	return func() {
		once.Do(func() {
			_, _ = lock.Exec(context.Background(), "SELECT pg_advisory_unlock(970602)")
			lock.Release()
		})
	}
}

func TestOnlineSnapshotV1CrashResumesAfterAcknowledgedChunk(t *testing.T) {
	ctx := t.Context()
	f := newOnlineV1Fixture(t, ctx, "crash")
	_, err := f.db.Exec(ctx, "ALTER PUBLICATION "+f.publication+" DROP TABLE public."+f.int8Table)
	require.NoError(t, err)
	_, err = f.db.Exec(ctx, "UPDATE public.online_v1_i4_crash SET payload = $1 WHERE id = 1", "checkpointed")
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(),
		replicationDisconnectHelperEnv+"=1", onlineSnapshotCrashHelperEnv+"=1",
		"CDC_TEST_HOST="+f.cfg.Host, "CDC_TEST_PORT="+strconv.Itoa(f.cfg.Port),
		"CDC_TEST_SLOT="+f.slot, "CDC_TEST_PUBLICATION="+f.publication,
		"CDC_TEST_METRIC_PORT=18084")
	child := startCapturedTestProcess(t, cmd)
	require.NoError(t, waitForHelperReady(child.stdout, 15*time.Second), "child must reach the second chunk without acknowledging it")
	_, err = f.db.Exec(ctx, "INSERT INTO public.online_v1_i4_crash(id,payload) VALUES (3,$1)", "unconfirmed")
	require.NoError(t, err)
	killCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	require.NoError(t, child.stop(killCtx))
	require.Eventually(t, func() bool {
		active, err := onlineV1SlotActive(ctx, f.db, f.slot)
		return err == nil && !active
	}, 5*time.Second, 100*time.Millisecond)
	require.False(t, onlineV1Completed(t, ctx, f.db, f.slot))
	_, err = f.db.Exec(ctx, "ALTER PUBLICATION "+f.publication+" ADD TABLE public."+f.int8Table)
	require.NoError(t, err)

	newTableRows := make(chan int64, 16)
	restartedSnapshot := make(chan format.SnapshotEventType, 16)
	firstTableRows := make(chan int32, 16)
	replayed := make(chan struct{}, 1)
	restartHandler := func(lCtx *replication.ListenerContext) {
		switch msg := lCtx.Message.(type) {
		case *format.Snapshot:
			if msg.EventType == format.SnapshotEventTypeData {
				switch msg.Table {
				case f.int4Table:
					firstTableRows <- msg.Data["id"].(int32)
				case f.int8Table:
					newTableRows <- msg.Data["id"].(int64)
				}
			}
			restartedSnapshot <- msg.EventType
		case *format.Insert:
			if msg.TableName == f.int4Table && msg.Decoded["id"] == int32(3) {
				replayed <- struct{}{}
			}
		}
		_ = lCtx.Ack()
	}
	restarted, restartedDone := startOnlineV1Connector(t, ctx, f.cfg, restartHandler)
	select {
	case event := <-restartedSnapshot:
		require.Equal(t, format.SnapshotEventTypeBegin, event)
	case <-time.After(10 * time.Second):
		t.Fatal("incomplete online snapshot was skipped on restart")
	}
	select {
	case <-replayed:
	case <-time.After(10 * time.Second):
		t.Fatal("unconfirmed committed WAL was not replayed after the crash")
	}
	select {
	case id := <-firstTableRows:
		require.Equal(t, int32(2), id, "restart must skip the checkpointed row but retry the unacknowledged row")
	case <-time.After(10 * time.Second):
		t.Fatal("unacknowledged snapshot row was not retried")
	}
	select {
	case id := <-newTableRows:
		require.Equal(t, int64(10_000_000_000), id, "restart must also scan the newly published table")
	case <-time.After(10 * time.Second):
		t.Fatal("new table was not scanned")
	}
	stopOnlineV1Connector(t, restarted, restartedDone)
}

func newOnlineV1Fixture(t *testing.T, ctx context.Context, suffix string) *onlineV1Fixture {
	t.Helper()
	adminCfg := config.Config{
		Host: Config.Host, Port: Config.Port, Username: "postgres", Password: "postgres", Database: Config.Database,
	}
	db, err := pgxpool.New(ctx, adminCfg.DSNWithoutSSL())
	require.NoError(t, err)

	f := &onlineV1Fixture{
		db:          db,
		int4Table:   "online_v1_i4_" + suffix,
		int8Table:   "online_v1_i8_" + suffix,
		publication: "online_v1_pub_" + suffix,
		slot:        "online_v1_slot_" + suffix,
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, _ = db.Exec(cleanup, "DELETE FROM public."+onlineV1ControlTable+" WHERE slot_name=$1", f.slot)
		_, _ = db.Exec(cleanup, "DROP PUBLICATION IF EXISTS "+f.publication)
		_, _ = db.Exec(cleanup,
			"SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=$1 AND NOT active", f.slot)
		_, _ = db.Exec(cleanup, "DROP TABLE IF EXISTS public."+f.int4Table+", public."+f.int8Table)
		db.Close()
	})

	_, err = db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS public.cdc_online_snapshot(
			slot_name text PRIMARY KEY,
			initial_lsn pg_lsn NOT NULL,
			scope text NOT NULL DEFAULT '',
			token text NOT NULL DEFAULT '',
			phase text NOT NULL DEFAULT '',
			completed boolean NOT NULL DEFAULT false,
			table_checkpoints jsonb NOT NULL DEFAULT '{}'::jsonb
		)`)
	require.NoError(t, err)
	_, err = db.Exec(ctx, fmt.Sprintf(`
		DROP TABLE IF EXISTS public.%s, public.%s;
		CREATE TABLE public.%s(id int4 PRIMARY KEY, payload text NOT NULL, body text NOT NULL DEFAULT '');
		CREATE TABLE public.%s(id int8 PRIMARY KEY, payload text NOT NULL);
		ALTER TABLE public.%s REPLICA IDENTITY FULL;
		ALTER TABLE public.%s REPLICA IDENTITY FULL;
		ALTER TABLE public.%s ALTER COLUMN body SET STORAGE EXTERNAL;
		INSERT INTO public.%s SELECT id, payload, (SELECT string_agg(md5(i::text), '' ORDER BY i)
			FROM generate_series(1, 256) i) FROM (VALUES (1, 'one'), (2, 'two')) AS seed(id, payload);
		INSERT INTO public.%s VALUES (10000000000, 'ten-billion')`,
		f.int4Table, f.int8Table, f.int4Table, f.int8Table,
		f.int4Table, f.int8Table, f.int4Table, f.int4Table, f.int8Table))
	require.NoError(t, err)
	_, err = db.Exec(ctx, "DROP PUBLICATION IF EXISTS "+f.publication)
	require.NoError(t, err)
	_, err = db.Exec(ctx, fmt.Sprintf(
		"CREATE PUBLICATION %s FOR TABLE public.%s, public.%s, public.%s WITH (publish='insert, update, delete, truncate')",
		f.publication, f.int4Table, f.int8Table, onlineV1ControlTable))
	require.NoError(t, err)

	var initial string
	err = db.QueryRow(ctx, "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')", f.slot).Scan(&initial)
	require.NoError(t, err)
	f.initialLSN, err = pq.ParseLSN(initial)
	require.NoError(t, err)
	confirmed, err := onlineV1ConfirmedLSN(ctx, db, f.slot)
	require.NoError(t, err)
	require.Equal(t, f.initialLSN, confirmed, "seed must use the fresh slot's actual confirmed_flush_lsn")
	_, err = db.Exec(ctx,
		"INSERT INTO public."+onlineV1ControlTable+"(slot_name, initial_lsn) VALUES ($1, $2::pg_lsn)",
		f.slot, initial)
	require.NoError(t, err)

	f.cfg = Config
	f.cfg.Publication.Name = f.publication
	f.cfg.Publication.CreateIfNotExists = false
	f.cfg.Publication.AllTables = false
	f.cfg.Publication.Operations = append(publication.Operations(nil), publication.OperationOptions...)
	f.cfg.Publication.Tables = publication.Tables{
		{Schema: "public", Name: f.int4Table, ReplicaIdentity: publication.ReplicaIdentityFull},
		{Schema: "public", Name: f.int8Table, ReplicaIdentity: publication.ReplicaIdentityFull},
		{Schema: "public", Name: onlineV1ControlTable, ReplicaIdentity: publication.ReplicaIdentityDefault},
	}
	f.cfg.Slot.Name = f.slot
	f.cfg.Slot.CreateIfNotExists = false
	f.cfg.Slot.ProtoVersion = 0
	f.cfg.Snapshot = config.SnapshotConfig{
		Enabled:  true,
		Mode:     config.SnapshotModeInitial,
		Strategy: config.SnapshotStrategyOnline,
		Tables: publication.Tables{
			{Schema: "public", Name: f.int4Table, ReplicaIdentity: publication.ReplicaIdentityFull},
			{Schema: "public", Name: f.int8Table, ReplicaIdentity: publication.ReplicaIdentityFull},
		},
	}
	return f
}

func startOnlineV1Connector(
	t *testing.T,
	ctx context.Context,
	cfg config.Config,
	handler replication.ListenerFunc,
) (cdc.Connector, <-chan struct{}) {
	t.Helper()
	connector, err := cdc.NewConnector(ctx, cfg, handler)
	require.NoError(t, err)
	t.Cleanup(connector.Close)
	done := make(chan struct{})
	go func() {
		defer close(done)
		connector.Start(ctx)
	}()
	ready, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	require.NoError(t, connector.WaitUntilReady(ready))
	return connector, done
}

func stopOnlineV1Connector(t *testing.T, connector cdc.Connector, done <-chan struct{}) {
	t.Helper()
	connector.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("online connector did not stop")
	}
}

func nextOnlineV1Event(
	t *testing.T,
	events <-chan onlineV1Event,
	errs <-chan error,
	timeout time.Duration,
) onlineV1Event {
	t.Helper()
	select {
	case err := <-errs:
		require.NoError(t, err)
	case ev := <-events:
		return ev
	case <-time.After(timeout):
		t.Fatal("timed out waiting for online snapshot event")
	}
	return onlineV1Event{}
}

func nextOnlineV1EventMatching(
	t *testing.T,
	events <-chan onlineV1Event,
	errs <-chan error,
	timeout time.Duration,
	match func(onlineV1Event) bool,
) onlineV1Event {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case err := <-errs:
			require.NoError(t, err)
		case ev := <-events:
			if match(ev) {
				return ev
			}
		case <-deadline:
			t.Fatal("timed out waiting for matching online snapshot event")
		}
	}
}

func onlineV1EventIndex(events []onlineV1Event, match func(onlineV1Event) bool) int {
	for i, ev := range events {
		if match(ev) {
			return i
		}
	}
	return -1
}

func requireOnlineV1SnapshotRow(
	t *testing.T,
	events []onlineV1Event,
	table string,
	id int64,
	beginAt, endAt int,
) {
	t.Helper()
	at := onlineV1EventIndex(events, func(ev onlineV1Event) bool {
		return ev.kind == "snapshot_data" && ev.table == table && ev.id == id
	})
	require.Greater(t, at, beginAt, "%s/%d must follow BEGIN", table, id)
	require.Less(t, at, endAt, "%s/%d must precede END", table, id)
}

func onlineV1Integer(value any) (int64, error) {
	switch n := value.(type) {
	case int16:
		return int64(n), nil
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	case int:
		return int64(n), nil
	default:
		return 0, fmt.Errorf("online snapshot id has type %T, want an integer", value)
	}
}

func onlineV1ReplicationSession(ctx context.Context, db *pgxpool.Pool, slotName string) (int32, string, error) {
	var pid int32
	var query string
	err := db.QueryRow(ctx, `
		SELECT s.active_pid, a.query
		FROM pg_replication_slots s
		JOIN pg_stat_activity a ON a.pid = s.active_pid
		WHERE s.slot_name = $1`, slotName).Scan(&pid, &query)
	return pid, strings.Join(strings.Fields(query), " "), err
}

func onlineV1ConfirmedLSN(ctx context.Context, db *pgxpool.Pool, slotName string) (pq.LSN, error) {
	var raw string
	if err := db.QueryRow(ctx,
		"SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name=$1", slotName).Scan(&raw); err != nil {
		return 0, err
	}
	return pq.ParseLSN(raw)
}

func onlineV1Completed(t *testing.T, ctx context.Context, db *pgxpool.Pool, slotName string) bool {
	t.Helper()
	var completed bool
	require.NoError(t, db.QueryRow(ctx,
		"SELECT completed FROM public."+onlineV1ControlTable+" WHERE slot_name=$1", slotName).Scan(&completed))
	return completed
}

func onlineV1SlotActive(ctx context.Context, db *pgxpool.Pool, slotName string) (bool, error) {
	var active bool
	err := db.QueryRow(ctx, "SELECT active FROM pg_replication_slots WHERE slot_name=$1", slotName).Scan(&active)
	return active, err
}
