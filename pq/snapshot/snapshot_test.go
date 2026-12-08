package snapshot

import (
	"io"
	"log/slog"
	"testing"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeColumnData(t *testing.T) {
	s := &Snapshotter{typeMap: pgtype.NewMap()}

	t.Run("decodes known OIDs via typeMap", func(t *testing.T) {
		val, err := s.decodeColumnData([]byte("42"), pgtype.Int4OID)
		require.NoError(t, err)
		assert.Equal(t, int32(42), val)

		val, err = s.decodeColumnData([]byte("hello"), pgtype.TextOID)
		require.NoError(t, err)
		assert.Equal(t, "hello", val)

		val, err = s.decodeColumnData([]byte("t"), pgtype.BoolOID)
		require.NoError(t, err)
		assert.Equal(t, true, val)
	})

	t.Run("falls back to string for unknown OID", func(t *testing.T) {
		val, err := s.decodeColumnData([]byte("custom_val"), 999999)
		require.NoError(t, err)
		assert.Equal(t, "custom_val", val)
	})

	t.Run("falls back to string when typeMap is nil", func(t *testing.T) {
		bare := &Snapshotter{}
		val, err := bare.decodeColumnData([]byte("42"), pgtype.Int4OID)
		require.NoError(t, err)
		assert.Equal(t, "42", val)
	})
}

func TestParseRow(t *testing.T) {
	logger.InitLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

	s := &Snapshotter{typeMap: pgtype.NewMap()}
	fields := []pgconn.FieldDescription{
		{Name: "id", DataTypeOID: pgtype.Int4OID},
		{Name: "name", DataTypeOID: pgtype.TextOID},
		{Name: "deleted_at", DataTypeOID: pgtype.TimestamptzOID},
		{Name: "bad_int", DataTypeOID: pgtype.Int4OID},
		{Name: "unknown", DataTypeOID: 999999},
	}
	row := [][]byte{
		[]byte("7"),
		[]byte("alice"),
		nil,
		[]byte("not_an_int"),
		[]byte("raw"),
	}

	got := s.parseRow(fields, row)
	assert.Equal(t, map[string]any{
		"id":         int32(7),
		"name":       "alice",
		"deleted_at": nil,
		"bad_int":    "not_an_int",
		"unknown":    "raw",
	}, got)
}
