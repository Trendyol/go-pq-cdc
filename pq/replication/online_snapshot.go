package replication

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/message/tuple"
	"github.com/Trendyol/go-pq-cdc/pq/snapshot"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

const onlineAckTimeout = 30 * time.Second

type onlineSnapshot interface {
	BeginChunk(context.Context) (*snapshot.OnlineChunk, error)
	ReadChunk(context.Context, *snapshot.OnlineChunk) error
	SaveCheckpoint(context.Context, *snapshot.OnlineChunk) error
	ControlOID() uint32
}

// onlineProcessor reads and delivers one event at a time during bootstrap. It
// stops after final HIGH's COMMIT, without reading ahead of the normal sink.
type onlineProcessor struct {
	stream    *stream
	snapshot  onlineSnapshot
	guard     *visibilityGuard
	window    *onlineWindow
	marker    string
	xid       uint32
	commitLSN pq.LSN
	done      bool
}

func (p *onlineProcessor) sinkLoop(ctx context.Context) error {
	if err := p.deliver(ctx, &Message{message: &format.Snapshot{
		EventType: format.SnapshotEventTypeBegin, ServerTime: time.Now().UTC(),
	}}); err != nil {
		return err
	}
	for !p.done && ctx.Err() == nil {
		if p.window == nil && p.xid == 0 {
			chunk, err := p.snapshot.BeginChunk(ctx)
			if err != nil {
				return err
			}
			p.window = &onlineWindow{chunk: chunk}
		}
		raw, err := p.readMessage(ctx)
		if err != nil {
			return err
		}
		if raw == nil {
			continue // Read timed out; retry the chunk or poll for WAL again.
		}
		if _, notice := raw.(*pgproto3.NoticeResponse); notice {
			continue
		}
		frame, ok := p.stream.extractPayload(raw)
		if !ok || len(frame.Data) == 0 {
			return fmt.Errorf("invalid online replication frame %T", raw)
		}
		if err := p.handlePayload(ctx, frame.Data); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (p *onlineProcessor) readMessage(ctx context.Context) (pgproto3.BackendMessage, error) {
	raw, err := p.stream.readMessage(ctx)
	if err == nil {
		return raw, nil
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if !pgconn.Timeout(err) {
		return nil, fmt.Errorf("receive online snapshot WAL: %w", err)
	}
	if p.stream.LoadXLogPos() == 0 {
		return nil, nil
	}
	return nil, p.stream.sendStandbyStatusUpdate(ctx)
}

func (p *onlineProcessor) readChunk(ctx context.Context) error {
	if err := p.snapshot.ReadChunk(ctx, p.window.chunk); err != nil {
		return err
	}
	return p.window.indexRows()
}

func (p *onlineProcessor) handlePayload(ctx context.Context, data []byte) error {
	switch data[0] {
	case message.PrimaryKeepaliveMessageByteID:
		keepalive, err := format.NewPrimaryKeepaliveMessage(data[1:])
		if err == nil && keepalive.ReplyRequested {
			return p.stream.sendStandbyStatusUpdate(ctx)
		}
		return err
	case message.XLogDataByteID:
	default:
		return fmt.Errorf("unexpected online replication frame %q", data[0])
	}

	xld, err := ParseXLogData(data[1:])
	if err != nil {
		return err
	}
	decoded, err := p.stream.decodeXLogData(xld, false)
	if err != nil {
		return fmt.Errorf("decode online snapshot WAL: %w", err)
	}
	if decoded == nil {
		if onlineMetadata(xld.WALData) {
			return nil
		}
		return errors.New("invalid online replication metadata")
	}
	switch m := decoded.(type) {
	case *format.Begin:
		if p.xid != 0 || m.Xid == 0 || m.FinalLSN == 0 {
			return errors.New("invalid begin in online snapshot")
		}
		p.xid, p.commitLSN = m.Xid, m.FinalLSN
		return nil
	case *format.Commit:
		if p.xid == 0 || m.CommitLSN != p.commitLSN || m.TransactionEndLSN <= m.CommitLSN {
			return errors.New("invalid commit in online snapshot")
		}
		err := p.commit(ctx, m)
		p.xid, p.commitLSN = 0, 0
		return err
	case *format.StreamStart, *format.StreamStop, *format.StreamCommit, *format.StreamAbort:
		return errors.New("unexpected streamed transaction in online snapshot")
	default:
		if p.xid == 0 {
			return errors.New("online snapshot received a change outside a transaction")
		}
	}
	return p.processMessage(ctx, &Message{
		message: decoded, xid: p.xid, commitLSN: p.commitLSN,
	})
}

func (p *onlineProcessor) processMessage(ctx context.Context, msg *Message) error {
	if commit, ok := msg.message.(*format.Commit); ok {
		return p.commit(ctx, commit)
	}
	if p.snapshot != nil {
		control := p.snapshot.ControlOID()
		if isOnlineControlRow(msg.message, control) {
			switch m := msg.message.(type) {
			case *format.Update:
				if p.window != nil && m.NewDecoded["slot_name"] == p.stream.config.Slot.Name &&
					m.NewDecoded["token"] == p.window.chunk.Token {
					phase, _ := m.NewDecoded["phase"].(string)
					if phase != "low" && phase != "high" {
						return fmt.Errorf("unexpected online snapshot marker phase %q", phase)
					}
					p.marker = phase
				}
			case *format.Delete:
				return errors.New("online snapshot control row was deleted")
			}
			return nil
		}
		if m, ok := msg.message.(*format.Truncate); ok {
			for _, oid := range m.RelationOIDs {
				if oid == control {
					return errors.New("online snapshot control table was truncated")
				}
			}
		}
	}
	if p.window != nil && p.window.open {
		if err := p.window.evict(msg.message); err != nil {
			return err
		}
	}
	if p.stream.isHeartbeatMessage(msg.message) {
		return nil
	}
	return p.deliver(ctx, msg)
}

func isOnlineControlRow(change any, oid uint32) bool {
	switch m := change.(type) {
	case *format.Relation:
		return m.OID == oid
	case *format.Insert:
		return m.OID == oid
	case *format.Update:
		return m.OID == oid
	case *format.Delete:
		return m.OID == oid
	}
	return false
}

func (p *onlineProcessor) commit(ctx context.Context, msg *format.Commit) error {
	// Listener ACKs precede COMMIT processing. Certify visibility before
	// confirming the slot, so a restarted scan can trust the skipped prefix.
	if p.guard != nil {
		waitCtx, cancel := context.WithTimeout(ctx, p.guard.cfg.Timeout)
		err := p.guard.wait(waitCtx, p.xid)
		cancel()
		if err != nil {
			return fmt.Errorf("%w: online snapshot transaction %d: %w", ErrVisibilityGuard, p.xid, err)
		}
	}
	switch p.marker {
	case "low":
		if p.window.open {
			return errors.New("duplicate online snapshot LOW")
		}

		// Later WAL remains on the slot while we read the page and write HIGH.
		if err := p.readChunk(ctx); err != nil {
			return err
		}
		p.window.open = true
	case "high":
		if !p.window.open {
			return errors.New("online snapshot HIGH arrived without LOW")
		}

		chunk := p.window.chunk
		rows := chunk.Rows
		last := len(rows) - 1
		for last >= 0 && rows[last] == nil {
			last--
		}

		for i, row := range rows {
			if row == nil { // Evicted by a committed change.
				continue
			}
			row.LSN = msg.CommitLSN
			row.IsLast = i == last && chunk.Last
			if err := p.deliver(ctx, &Message{message: row}); err != nil {
				return err
			}
		}

		if chunk.Last {
			if err := p.deliver(ctx, &Message{message: &format.Snapshot{
				EventType: format.SnapshotEventTypeEnd, LSN: msg.CommitLSN, ServerTime: msg.CommitTime,
			}}); err != nil {
				return err
			}
		}

		if err := p.snapshot.SaveCheckpoint(ctx, chunk); err != nil {
			return err
		}
		p.window = nil
		p.done = chunk.Last
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	p.stream.updateBootstrapPosition(msg.TransactionEndLSN)
	if p.marker != "" {
		// Send feedback at LOW and HIGH instead of waiting for the next periodic update.
		// This reduces the chance of replaying CDC changes older than an emitted
		// snapshot row. Replay is still possible if PostgreSQL has not advanced the slot.
		if err := p.stream.sendStandbyStatusUpdate(ctx); err != nil {
			return fmt.Errorf("error on sending confirmedXLogPos on %s marker, %v", p.marker, err)
		}
	}

	p.marker = ""
	return nil
}

// Report only the safe frontier during bootstrap, even if PostgreSQL has sent
// a higher WAL tip. The status updater reads both positions together.
func (s *stream) updateBootstrapPosition(lsn pq.LSN) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.confirmedXLogPos = max(s.confirmedXLogPos, lsn)
	s.lastXLogPos = s.confirmedXLogPos
}

// deliver doesn't move any WAL cursor. Wait for one durable event at a time,
// including snapshot notifications, before accepting the next COMMIT boundary.
func (p *onlineProcessor) deliver(ctx context.Context, msg *Message) error {
	ctx, cancel := context.WithTimeout(ctx, onlineAckTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}
	ack := make(chan struct{})
	var once sync.Once
	p.stream.dispatchToListener(ctx, msg, func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		once.Do(func() { close(ack) })
		return nil
	})
	select {
	case <-ack:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

type onlineWindow struct {
	chunk *snapshot.OnlineChunk
	index map[int64]int
	open  bool
}

func (w *onlineWindow) indexRows() error {
	w.index = make(map[int64]int, len(w.chunk.Rows))
	for i, row := range w.chunk.Rows {
		key, err := onlineKey(row.Data[w.chunk.Key])
		if err != nil {
			return err
		}
		w.index[key] = i
	}
	return nil
}

func (w *onlineWindow) evict(change any) error {
	schema, table := w.chunk.Schema, w.chunk.Table
	switch m := change.(type) {
	case *format.Insert:
		if m.TableNamespace == schema && m.TableName == table {
			return w.remove(m.Decoded[w.chunk.Key])
		}
	case *format.Update:
		if m.TableNamespace == schema && m.TableName == table {
			if m.OldTupleType != format.UpdateTupleTypeOld {
				return fmt.Errorf("online snapshot update of %s.%s lacks FULL identity", schema, table)
			}
			if m.NewTupleData != nil {
				for _, c := range m.NewTupleData.Columns {
					if c.DataType == tuple.DataTypeToast {
						return fmt.Errorf("online snapshot update of %s.%s has unresolved TOAST", schema, table)
					}
				}
			}
			if err := w.remove(m.OldDecoded[w.chunk.Key]); err != nil {
				return err
			}
			return w.remove(m.NewDecoded[w.chunk.Key])
		}
	case *format.Delete:
		if m.TableNamespace == schema && m.TableName == table {
			return w.remove(m.OldDecoded[w.chunk.Key])
		}
	case *format.Truncate:
		for _, rel := range m.Relations {
			if rel.Namespace == schema && rel.Name == table {
				clear(w.index)
				clear(w.chunk.Rows)
				break
			}
		}
	}
	return nil
}

func (w *onlineWindow) remove(value any) error {
	k, err := onlineKey(value)
	if err != nil {
		return err
	}
	if i, ok := w.index[k]; ok {
		w.chunk.Rows[i] = nil
		delete(w.index, k)
	}
	return nil
}

func onlineKey(v any) (int64, error) {
	switch n := v.(type) {
	case int32:
		return int64(n), nil
	case int64:
		return n, nil
	default:
		return 0, fmt.Errorf("online snapshot expected a non-null integer primary key, got %T", v)
	}
}

func onlineMetadata(b []byte) bool {
	if len(b) == 0 || b[len(b)-1] != 0 {
		return false
	}
	switch message.Type(b[0]) {
	case message.TypeByte:
		return len(b) >= 7 && bytes.Count(b[5:], []byte{0}) == 2
	case message.OriginByte:
		return len(b) >= 10 && bytes.Count(b[9:], []byte{0}) == 1
	}
	return false
}
