package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"
)

type checkpointTestConn struct {
	onlineSQLConn // Fail if saving a checkpoint uses anything other than Exec.
	exec          func(string, ...any) (pgconn.CommandTag, error)
}

func (c checkpointTestConn) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	return c.exec(sql, args...)
}

func TestOnlineSaveCheckpoint(t *testing.T) {
	cursor, upper := int64(10), int64(20)
	nextCursor := int64(15)
	first, second := uint32(101), uint32(102)
	tests := []struct {
		name                  string
		chunk                 OnlineChunk
		wantTable             *uint32
		wantCursor, wantUpper *int64
	}{
		{"resume within table", OnlineChunk{cursor: &nextCursor, upper: &upper}, &first, &nextCursor, &upper},
		{"advance to next table", OnlineChunk{tableDone: true}, &second, nil, nil},
		{"complete final table", OnlineChunk{tableDone: true, Last: true}, nil, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tables := []onlineTable{{oid: first, cursor: &cursor, upper: &upper}}
			if !tt.chunk.Last {
				tables = append(tables, onlineTable{oid: second})
			}
			tt.chunk.Token = "attempt"
			o := Online{tables: tables, slot: "slot", scope: "scope"}
			writes := 0
			o.conn = checkpointTestConn{exec: func(sql string, args ...any) (pgconn.CommandTag, error) {
				writes++
				require.NotContains(t, sql, "checkpoint_lsn")
				require.Contains(t, sql, "token = $3 AND NOT completed AND phase = 'high'")
				require.Equal(t, []any{"slot", "scope", "attempt", `""."":101:""`}, args[:4])
				var checkpoint onlineTableCheckpoint
				require.NoError(t, json.Unmarshal(args[4].([]byte), &checkpoint))
				require.Equal(t, onlineTableCheckpoint{Cursor: tt.wantCursor, Upper: tt.wantUpper, Done: tt.chunk.tableDone}, checkpoint)
				require.Equal(t, tt.chunk.Last, args[5])
				return pgconn.NewCommandTag("UPDATE 1"), nil
			}}
			require.NoError(t, o.SaveCheckpoint(t.Context(), &tt.chunk))
			require.Equal(t, 1, writes)
			if tt.wantTable == nil {
				require.Empty(t, o.tables)
			} else {
				require.NotEmpty(t, o.tables)
				require.Equal(t, *tt.wantTable, o.tables[0].oid)
				require.Equal(t, tt.wantCursor, o.tables[0].cursor)
				require.Equal(t, tt.wantUpper, o.tables[0].upper)
			}
		})
	}
}

func TestOnlineSaveCheckpointKeepsScanPositionOnFailure(t *testing.T) {
	writeErr := errors.New("write failed")
	for _, tt := range []struct {
		name, tag string
		err       error
	}{
		{"SQL error", "", writeErr},
		{"stale marker", "UPDATE 0", nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cursor, upper := int64(10), int64(20)
			want := []onlineTable{{oid: 101, cursor: &cursor, upper: &upper}, {oid: 102}}
			o := Online{tables: append([]onlineTable(nil), want...), conn: checkpointTestConn{exec: func(string, ...any) (pgconn.CommandTag, error) {
				return pgconn.NewCommandTag(tt.tag), tt.err
			}}}
			err := o.SaveCheckpoint(t.Context(), &OnlineChunk{tableDone: true})
			if tt.err != nil {
				require.ErrorIs(t, err, tt.err)
			} else {
				require.ErrorContains(t, err, "control row is missing or changed")
			}
			require.Equal(t, want, o.tables)
		})
	}
}
