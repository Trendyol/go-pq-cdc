package snapshot

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Trendyol/go-pq-cdc/logger"
	"github.com/Trendyol/go-pq-cdc/pq"
	"github.com/Trendyol/go-pq-cdc/pq/message/format"
	"github.com/Trendyol/go-pq-cdc/pq/publication"
	"github.com/go-playground/errors"
)

type primaryKeyColumn struct {
	Name     string
	DataType string
}

type physicalTable struct {
	Schema string
	Name   string
}

// initializeCoordinator sets up the snapshot job as coordinator
// 1. Cleanup any incomplete job (from previous crash)
// 2. Create metadata and chunks
// 3. Export snapshot for workers
func (s *Snapshotter) initializeCoordinator(ctx context.Context, slotName string, currentLSN pq.LSN) error {
	logger.Debug("[coordinator] initializing job", "slotName", slotName)

	// Check if job already exists
	existingJob, err := s.loadJob(ctx, slotName)
	if err == nil && existingJob != nil && !existingJob.Completed {
		// Incomplete job found - coordinator crashed during snapshot
		// PROBLEM: Old snapshot transaction is gone, old LSN is stale
		// SOLUTION: Restart snapshot from scratch to maintain consistency
		logger.Warn("[coordinator] incomplete job found, restarting from scratch")
		logger.Info("[coordinator] reason: stale LSN would cause data duplication")

		if err = s.cleanupJob(ctx, slotName); err != nil {
			return errors.Wrap(err, "cleanup incomplete job")
		}

		logger.Info("[coordinator] cleanup complete, starting fresh")
		// Fall through to create fresh metadata
	}

	// IMPORTANT: Export snapshot FIRST, then create chunks within same snapshot view
	if err := s.exportSnapshotTransaction(ctx); err != nil {
		return errors.Wrap(err, "export snapshot")
	}

	// Create metadata and chunks using the snapshot connection
	// This guarantees chunk boundaries match the exported snapshot
	if err := s.createMetadata(ctx, slotName, currentLSN); err != nil {
		return errors.Wrap(err, "create metadata")
	}

	logger.Debug("[coordinator] initialization complete")
	return nil
}

// createMetadata captures LSN, creates job and chunks metadata
func (s *Snapshotter) createMetadata(ctx context.Context, slotName string, currentLSN pq.LSN) error {
	logger.Info("[coordinator] creating metadata and chunks")

	job := &Job{
		SlotName:    slotName,
		SnapshotID:  s.cachedSnapshotID,
		SnapshotLSN: currentLSN,
		StartedAt:   time.Now().UTC(),
		Completed:   false,
	}

	// Create chunks for each table using snapshot-consistent connection
	totalChunks := 0
	for _, table := range s.tables {
		chunks, err := s.createTableChunksWithConn(ctx, s.exportSnapshotConn, slotName, table)
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("create chunks for %s.%s", table.Schema, table.Name))
		}

		// Save chunks using batch insert for performance (critical for 100k+ chunks)
		if err := s.saveChunksBatch(ctx, chunks); err != nil {
			return errors.Wrap(err, "save chunks batch")
		}

		totalChunks += len(chunks)
		logger.Info("[coordinator] chunks created",
			"table", fmt.Sprintf("%s.%s", table.Schema, table.Name),
			"chunks", len(chunks))
	}

	job.TotalChunks = totalChunks

	// Save job metadata
	if err := s.saveJob(ctx, job); err != nil {
		return errors.Wrap(err, "save job")
	}

	logger.Info("[coordinator] metadata committed", "totalChunks", totalChunks, "lsn", currentLSN.String())
	return nil
}

// exportSnapshotTransaction begins a REPEATABLE READ transaction and exports snapshot ID
// This transaction is kept OPEN for workers to use the same snapshot
// The snapshot ID is cached and will be used when creating job metadata
func (s *Snapshotter) exportSnapshotTransaction(ctx context.Context) error {
	exportSnapshotConn, err := pq.NewConnection(ctx, s.dsn)
	if err != nil {
		return errors.Wrap(err, "create pg export snapshot connection")
	}

	cleanupFailedExportConnection := func() {
		_ = s.execSQL(ctx, exportSnapshotConn, "ROLLBACK")
		_ = exportSnapshotConn.Close(ctx)

		s.keepaliveMu.Lock()
		if s.exportSnapshotConn == exportSnapshotConn {
			s.exportSnapshotConn = nil
		}
		s.exportConnClosed = true
		s.keepaliveMu.Unlock()
	}

	s.keepaliveMu.Lock()
	s.exportSnapshotConn = exportSnapshotConn
	s.exportConnClosed = false
	s.keepaliveMu.Unlock()

	logger.Info("[coordinator] exporting snapshot")

	// Disable timeouts for snapshot transaction
	if err := s.execSQL(ctx, exportSnapshotConn, "SET idle_in_transaction_session_timeout = 0"); err != nil {
		cleanupFailedExportConnection()
		return errors.Wrap(err, "set idle timeout")
	}

	if err := s.execSQL(ctx, exportSnapshotConn, "SET statement_timeout = 0"); err != nil {
		cleanupFailedExportConnection()
		return errors.Wrap(err, "set statement timeout")
	}

	// Start transaction on snapshot connection (will stay open)
	if err := s.execSQL(ctx, exportSnapshotConn, "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ"); err != nil {
		cleanupFailedExportConnection()
		return errors.Wrap(err, "begin snapshot transaction")
	}

	// Export snapshot and cache the ID for later use in createMetadata
	snapshotID, err := s.exportSnapshot(ctx, exportSnapshotConn)
	if err != nil {
		cleanupFailedExportConnection()
		return errors.Wrap(err, "export snapshot")
	}

	s.startSnapshotKeepalive(ctx, exportSnapshotConn)

	// Cache snapshot ID - will be used when creating job metadata
	s.cachedSnapshotID = snapshotID

	logger.Info("[coordinator] snapshot exported", "snapshotID", snapshotID)
	logger.Info("[coordinator] snapshot transaction ready for workers")
	return nil
}

func (s *Snapshotter) snapshotTransactionKeepalive(ctx context.Context, conn pq.Connection, done chan struct{}) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	defer close(done)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Keepalive: SELECT 1
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			_ = s.execSQL(pingCtx, conn, "SELECT 1")
			cancel()
		}
	}
}

// CleanupJobForSlot is the public API to clean up job metadata for a specific slot
// This is used by the forceResnapshot feature to allow reprocessing
// IMPORTANT: Only deletes data for the specified slot, not affecting other connectors
func (s *Snapshotter) CleanupJobForSlot(ctx context.Context, slotName string) error {
	return s.cleanupJob(ctx, slotName)
}

// cleanupJob removes metadata for an incomplete snapshot job
func (s *Snapshotter) cleanupJob(ctx context.Context, slotName string) error {
	return s.retryDBOperation(ctx, func() error {
		// Delete chunks
		chunksQuery := fmt.Sprintf(`
			DELETE FROM %s
			WHERE slot_name = '%s'
		`, chunksTableName, slotName)

		if _, err := s.execQuery(ctx, s.metadataConn, chunksQuery); err != nil {
			return errors.Wrap(err, "delete chunks")
		}

		// Delete job
		jobQuery := fmt.Sprintf(`
			DELETE FROM %s
			WHERE slot_name = '%s'
		`, jobTableName, slotName)

		if _, err := s.execQuery(ctx, s.metadataConn, jobQuery); err != nil {
			return errors.Wrap(err, "delete job")
		}

		logger.Info("[metadata] job cleaned up", "slotName", slotName)
		return nil
	})
}

// setupJob initializes tables, handles coordinator election, and returns the job
// Returns: job, isCoordinator flag, error
func (s *Snapshotter) setupJob(ctx context.Context, slotName, instanceID string) (bool, error) {
	if err := s.initTables(ctx); err != nil {
		return false, errors.Wrap(err, "initialize tables")
	}

	lockAcquired, err := s.tryAcquireCoordinatorLock(ctx, slotName)
	if err != nil {
		return false, errors.Wrap(err, "acquire coordinator lock")
	}

	if lockAcquired {
		currentLSN, err := s.getCurrentLSN(ctx)
		if err != nil {
			return false, errors.Wrap(err, "get current LSN")
		}

		logger.Debug("[snapshot] elected as coordinator", "instanceID", instanceID)
		if err := s.initializeCoordinator(ctx, slotName, currentLSN); err != nil {
			return false, errors.Wrap(err, "initialize coordinator")
		}
		return true, nil
	}

	logger.Debug("[snapshot] joining as worker", "instanceID", instanceID)
	if err = s.waitForCoordinator(ctx, slotName); err != nil {
		return false, errors.Wrap(err, "wait for coordinator")
	}

	return false, nil
}

func (s *Snapshotter) initTables(ctx context.Context) error {
	// Check if job table exists
	jobTableExists, err := pq.TableExists(ctx, s.metadataConn, "public", jobTableName)
	if err != nil {
		return errors.Wrap(err, "check job table existence")
	}

	if !jobTableExists {
		jobTableSQL := fmt.Sprintf(`
			CREATE TABLE %s (
				slot_name TEXT PRIMARY KEY,
				snapshot_id TEXT NOT NULL,
				snapshot_lsn TEXT NOT NULL,
				started_at TIMESTAMP NOT NULL,
				completed BOOLEAN DEFAULT FALSE,
				total_chunks INT NOT NULL DEFAULT 0,
				completed_chunks INT NOT NULL DEFAULT 0
			)
		`, jobTableName)

		if err := s.execSQL(ctx, s.metadataConn, jobTableSQL); err != nil {
			return errors.Wrap(err, "create job table")
		}
		logger.Debug("[metadata] job table created")
	} else {
		logger.Debug("[metadata] job table already exists, skipping creation")
	}

	// Check if chunks table exists
	chunksTableExists, err := pq.TableExists(ctx, s.metadataConn, "public", chunksTableName)
	if err != nil {
		return errors.Wrap(err, "check chunks table existence")
	}

	if !chunksTableExists {
		chunksTableSQL := fmt.Sprintf(`
			CREATE TABLE %s (
				id SERIAL PRIMARY KEY,
				slot_name TEXT NOT NULL,
				table_schema TEXT NOT NULL,
				table_name TEXT NOT NULL,
				physical_table_schema TEXT,
				physical_table_name TEXT,
				chunk_index INT NOT NULL,
				chunk_start BIGINT NOT NULL,
				chunk_size BIGINT NOT NULL,
				range_start BIGINT,
				range_end BIGINT,
				block_start BIGINT,
				block_end BIGINT,
				is_last_chunk BOOLEAN NOT NULL DEFAULT FALSE,
				partition_strategy TEXT NOT NULL DEFAULT 'offset',
				status TEXT NOT NULL DEFAULT 'pending',
				claimed_by TEXT,
				claimed_at TIMESTAMP,
				heartbeat_at TIMESTAMP,
				completed_at TIMESTAMP,
				rows_processed BIGINT DEFAULT 0,
				UNIQUE(slot_name, table_schema, table_name, chunk_index)
			)
		`, chunksTableName)

		if err := s.execSQL(ctx, s.metadataConn, chunksTableSQL); err != nil {
			return errors.Wrap(err, "create chunks table")
		}
		logger.Debug("[metadata] chunks table created")
	} else {
		logger.Debug("[metadata] chunks table already exists, skipping creation")
	}

	// Create indexes for efficient queries
	indexes := map[string]string{
		"idx_chunks_claim":  fmt.Sprintf("CREATE INDEX idx_chunks_claim ON %s(slot_name, status, claimed_at) WHERE status IN ('pending', 'in_progress')", chunksTableName),
		"idx_chunks_status": fmt.Sprintf("CREATE INDEX idx_chunks_status ON %s(slot_name, status)", chunksTableName),
	}

	for indexName, indexSQL := range indexes {
		exists, err := pq.IndexExists(ctx, s.metadataConn, "public", indexName)
		if err != nil {
			return errors.Wrap(err, fmt.Sprintf("check index %s existence", indexName))
		}

		if !exists {
			if err := s.execSQL(ctx, s.metadataConn, indexSQL); err != nil {
				return errors.Wrap(err, fmt.Sprintf("create index %s", indexName))
			}
			logger.Debug("[metadata] index created", "index", indexName)
		} else {
			logger.Debug("[metadata] index already exists, skipping creation", "index", indexName)
		}
	}

	// Apply schema migrations for backward compatibility
	if err := s.migrateSchema(ctx); err != nil {
		return errors.Wrap(err, "migrate snapshot schema")
	}

	logger.Debug("[metadata] snapshot tables initialized")
	return nil
}

// migrateSchema applies idempotent schema migrations to ensure backward compatibility
// This allows seamless upgrades when new columns are added to metadata tables
func (s *Snapshotter) migrateSchema(ctx context.Context) error {
	// These ALTER statements are idempotent (IF NOT EXISTS) and safe to run on every startup
	migrations := []struct{ column, definition string }{
		// CTID block partitioning fields
		{"block_start", "BIGINT"},
		{"block_end", "BIGINT"},
		{"is_last_chunk", "BOOLEAN DEFAULT FALSE"},
		{"partition_strategy", "TEXT DEFAULT 'offset'"},
		// Integer range partitioning fields
		{"range_start", "BIGINT"},
		{"range_end", "BIGINT"},
		// Physical relation used when the configured table is a partitioned root
		{"physical_table_schema", "TEXT"},
		{"physical_table_name", "TEXT"},
	}

	columns := make([]string, 0, len(migrations))
	for _, m := range migrations {
		columns = append(columns, "'"+m.column+"'")
		stmt := fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s", chunksTableName, m.column, m.definition)
		if err := s.execSQL(ctx, s.metadataConn, stmt); err != nil {
			// A role that does not own the table fails here even when the column exists,
			// so the statement error alone is not fatal; the check below decides.
			logger.Warn("[migration] failed to apply migration statement",
				"statement", stmt,
				"error", err)
		}
	}

	results, err := s.execQuery(ctx, s.metadataConn, fmt.Sprintf(
		"SELECT COUNT(*) FROM pg_attribute WHERE attrelid = to_regclass('%s') AND NOT attisdropped AND attname IN (%s)",
		chunksTableName, strings.Join(columns, ", "),
	))
	if err != nil {
		return errors.Wrap(err, "verify chunks table columns")
	}
	if len(results) == 0 || len(results[0].Rows) == 0 || string(results[0].Rows[0][0]) != strconv.Itoa(len(migrations)) {
		return fmt.Errorf("%s is missing columns required by this version; run the ADD COLUMN migrations as the table owner (see the migration warnings above)", chunksTableName)
	}

	logger.Debug("[migration] schema migration completed")
	return nil
}

// getCurrentLSN gets the current Write-Ahead Log LSN
func (s *Snapshotter) getCurrentLSN(ctx context.Context) (pq.LSN, error) {
	var lsn pq.LSN

	err := s.retryDBOperation(ctx, func() error {
		results, err := s.execQuery(ctx, s.metadataConn, "SELECT pg_current_wal_lsn()")
		if err != nil {
			return errors.Wrap(err, "execute pg_current_wal_lsn")
		}

		if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
			return errors.New("no LSN returned")
		}

		lsnStr := string(results[0].Rows[0][0])
		lsn, err = pq.ParseLSN(lsnStr)
		if err != nil {
			return errors.Wrap(err, "parse LSN")
		}

		return nil
	})

	return lsn, err
}

// processChunk processes a single chunk
func (s *Snapshotter) processChunk(ctx context.Context, conn pq.Connection, chunk *Chunk, lsn pq.LSN, handler Handler) (int64, error) {
	// Resolve columns from table config (should probably store these in the )
	chunk.TableColumns = s.getSnapshotColumns(chunk.TableSchema, chunk.TableName)

	// Get ORDER BY clause for the table
	physicalSchema, physicalName := chunk.queryTable()
	table := publication.Table{
		Schema:  physicalSchema,
		Name:    physicalName,
		Columns: chunk.TableColumns,
	}

	orderByClause, pkColumns, err := s.getOrderByClause(ctx, conn, table)
	if err != nil {
		return 0, errors.Wrap(err, "get order by clause")
	}

	queryCondition := s.getQueryCondition(chunk.TableSchema, chunk.TableName)

	// Build query for this chunk
	query := s.buildChunkQuery(chunk, orderByClause, pkColumns, queryCondition)

	logger.Debug("[chunk] executing query", "query", query)

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		return 0, errors.Wrap(err, "execute chunk query")
	}

	if len(results) == 0 || len(results[0].Rows) == 0 {
		// Empty chunk
		return 0, nil
	}

	result := results[0]
	rowCount := int64(len(result.Rows))

	chunkTime := time.Now().UTC()

	// Process each row
	for i, row := range result.Rows {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		rowData := s.parseRow(result.FieldDescriptions, row)

		lastInChunk := i == len(result.Rows)-1

		// Send data event
		_ = handler(&format.Snapshot{
			EventType:   format.SnapshotEventTypeData,
			Table:       chunk.TableName,
			Schema:      chunk.TableSchema,
			Data:        rowData,
			ServerTime:  chunkTime,
			LSN:         lsn,
			IsLast:      lastInChunk && rowCount < chunk.ChunkSize,
			LastInChunk: lastInChunk,
		})
	}

	return rowCount, nil
}

func (s *Snapshotter) getQueryCondition(tableSchema, tableName string) string {
	normalizedSchema := tableSchema
	if normalizedSchema == "" {
		normalizedSchema = "public"
	}

	for _, table := range s.tables {
		tblSchema := table.Schema
		if tblSchema == "" {
			tblSchema = "public"
		}
		if tblSchema == normalizedSchema && table.Name == tableName && table.QueryCondition != "" {
			return table.QueryCondition
		}
	}

	return s.config.QueryCondition
}

func andCondition(existing, extra string) string {
	if existing == "" {
		if extra == "" {
			return ""
		}
		return "(" + extra + ")"
	}
	if extra == "" {
		return existing
	}
	return fmt.Sprintf("%s AND (%s)", existing, extra)
}

func (s *Snapshotter) buildChunkQuery(chunk *Chunk, orderByClause string, pkColumns []string, queryCondition string) string {
	switch chunk.PartitionStrategy {
	case PartitionStrategyIntegerRange:
		return s.buildIntegerRangeQuery(chunk, orderByClause, pkColumns, queryCondition)
	case PartitionStrategyCTIDBlock:
		return s.buildCTIDBlockQuery(chunk, queryCondition)
	case PartitionStrategyOffset:
		fallthrough
	default:
		return s.buildOffsetQuery(chunk, orderByClause, queryCondition)
	}
}

func (s *Snapshotter) buildIntegerRangeQuery(chunk *Chunk, orderByClause string, pkColumns []string, queryCondition string) string {
	if chunk.hasRangeBounds() && len(pkColumns) == 1 {
		pkColumn := pkColumns[0]
		cols := selectSnapshotColumns(chunk.TableColumns)
		whereClause := fmt.Sprintf("%s >= %d AND %s <= %d", pkColumn, *chunk.RangeStart, pkColumn, *chunk.RangeEnd)
		whereClause = andCondition(whereClause, queryCondition)
		return fmt.Sprintf(
			"SELECT %s FROM %s WHERE %s ORDER BY %s LIMIT %d",
			cols,
			chunk.from(),
			whereClause,
			orderByClause,
			chunk.ChunkSize,
		)
	}
	// Fallback to offset
	return s.buildOffsetQuery(chunk, orderByClause, queryCondition)
}

func (s *Snapshotter) buildCTIDBlockQuery(chunk *Chunk, queryCondition string) string {
	cols := selectSnapshotColumns(chunk.TableColumns)
	from := chunk.from()
	// Empty table or single chunk without block info - select all
	if chunk.BlockStart == nil {
		if queryCondition != "" {
			return fmt.Sprintf("SELECT %s FROM %s WHERE (%s)", cols, from, queryCondition)
		}
		return fmt.Sprintf("SELECT %s FROM %s", cols, from)
	}

	// Last chunk (BlockEnd is nil): no upper bound to catch rows added after metadata creation
	// This prevents missing rows that were inserted between chunk creation and snapshot export
	if chunk.BlockEnd == nil || chunk.IsLastChunk {
		whereClause := fmt.Sprintf("ctid >= '(%d,0)'::tid", *chunk.BlockStart)
		whereClause = andCondition(whereClause, queryCondition)
		return fmt.Sprintf(
			"SELECT %s FROM %s WHERE %s",
			cols, from, whereClause,
		)
	}

	// Normal chunk: use bounded CTID range [BlockStart, BlockEnd)
	// ctid format: (block_number, tuple_index)
	whereClause := fmt.Sprintf("ctid >= '(%d,0)'::tid AND ctid < '(%d,0)'::tid", *chunk.BlockStart, *chunk.BlockEnd)
	whereClause = andCondition(whereClause, queryCondition)
	return fmt.Sprintf(
		"SELECT %s FROM %s WHERE %s",
		cols,
		from,
		whereClause,
	)
}

func (s *Snapshotter) buildOffsetQuery(chunk *Chunk, orderByClause string, queryCondition string) string {
	cols := selectSnapshotColumns(chunk.TableColumns)
	from := chunk.from()
	where := ""
	if queryCondition != "" {
		where = " WHERE (" + queryCondition + ")"
	}
	return fmt.Sprintf(
		"SELECT %s FROM %s%s ORDER BY %s LIMIT %d OFFSET %d",
		cols,
		from,
		where,
		orderByClause,
		chunk.ChunkSize,
		chunk.ChunkStart,
	)
}

// getOrderByClause returns the ORDER BY clause for a table
func (s *Snapshotter) getOrderByClause(ctx context.Context, conn pq.Connection, table publication.Table) (string, []string, error) {
	if entry, ok := s.loadOrderByCache(table); ok {
		return entry.clause, cloneStringSlice(entry.columns), nil
	}

	columns, err := s.getPrimaryKeyColumnsDetailed(ctx, conn, table)
	if err != nil {
		return "", nil, err
	}

	if len(columns) > 0 {
		var columnNames []string
		for _, column := range columns {
			columnNames = append(columnNames, column.Name)
		}
		orderBy := strings.Join(columnNames, ", ")
		logger.Debug("[chunk] using primary key for ordering", "table", table.Name, "orderBy", orderBy)
		s.storeOrderByCache(table, orderBy, columnNames)
		return orderBy, columnNames, nil
	}

	// No primary key, use ctid (PostgreSQL internal row identifier)
	logger.Debug("[chunk] no primary key, using ctid", "table", table.Name)
	s.storeOrderByCache(table, "ctid", nil)
	return "ctid", nil, nil
}

func (s *Snapshotter) loadOrderByCache(table publication.Table) (orderByCacheEntry, bool) {
	key := s.orderByCacheKey(table)

	s.orderByMu.RLock()
	entry, ok := s.orderByCache[key]
	s.orderByMu.RUnlock()

	if !ok {
		return orderByCacheEntry{}, false
	}

	return orderByCacheEntry{
		clause:  entry.clause,
		columns: cloneStringSlice(entry.columns),
	}, true
}

func (s *Snapshotter) storeOrderByCache(table publication.Table, clause string, columns []string) {
	key := s.orderByCacheKey(table)

	s.orderByMu.Lock()
	s.orderByCache[key] = orderByCacheEntry{
		clause:  clause,
		columns: cloneStringSlice(columns),
	}
	s.orderByMu.Unlock()
}

func (s *Snapshotter) orderByCacheKey(table publication.Table) string {
	return fmt.Sprintf("%s.%s", table.Schema, table.Name)
}

func cloneStringSlice(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

// createTableChunksWithConn divides a table into chunks using the specified connection.
// If user specified a SnapshotPartitionStrategy in table config, use that directly.
// Otherwise, auto-detect:
//   - Priority 1: Integer Range (fastest for sequential integer PKs)
//   - Priority 2: CTID Block (fast for any table)
//   - Priority 3: Offset (slow fallback)
func (s *Snapshotter) createTableChunksWithConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table) ([]*Chunk, error) {
	partitions, partitioned, err := s.getLeafPartitions(ctx, conn, table)
	if err != nil {
		return nil, err
	}
	if partitioned {
		chunks := make([]*Chunk, 0)
		queryCondition := s.getQueryCondition(table.Schema, table.Name)
		if len(partitions) == 0 {
			return []*Chunk{{
				SlotName:          slotName,
				TableSchema:       table.Schema,
				TableName:         table.Name,
				TableColumns:      table.Columns,
				ChunkSize:         s.config.ChunkSize,
				Status:            ChunkStatusPending,
				PartitionStrategy: PartitionStrategyOffset,
			}}, nil
		}
		if s.leafRoots == nil {
			s.leafRoots = make(map[string]string)
		}
		for _, partition := range partitions {
			s.leafRoots[partition.Schema+"."+partition.Name] = table.Name
			physical := table
			physical.Schema = partition.Schema
			physical.Name = partition.Name
			physical.QueryCondition = queryCondition
			physical.Partitioned = false

			partitionChunks := s.createTableChunksForPhysicalTable(ctx, conn, slotName, physical)
			for _, chunk := range partitionChunks {
				chunk.TableSchema = table.Schema
				chunk.TableName = table.Name
				chunk.TableColumns = table.Columns
				chunk.PhysicalTableSchema = partition.Schema
				chunk.PhysicalTableName = partition.Name
				chunk.ChunkIndex = len(chunks)
				chunks = append(chunks, chunk)
			}
		}
		return chunks, nil
	}

	return s.createTableChunksForPhysicalTable(ctx, conn, slotName, table), nil
}

func (s *Snapshotter) createTableChunksForPhysicalTable(ctx context.Context, conn pq.Connection, slotName string, table publication.Table) []*Chunk {
	// Check if user explicitly specified a partition strategy
	if table.SnapshotPartitionStrategy != publication.SnapshotPartitionStrategyAuto {
		return s.createChunksWithStrategyConn(ctx, conn, slotName, table, table.SnapshotPartitionStrategy)
	}

	// Auto-detect strategy based on PK type
	return s.createChunksAutoDetectConn(ctx, conn, slotName, table)
}

// sizingFrom returns the FROM target for coordinator sizing queries (see fromClause).
func (s *Snapshotter) sizingFrom(schema, name string) string {
	if root, ok := s.leafRoots[schema+"."+name]; ok {
		return fromClause(schema, name, root)
	}
	return schema + "." + name
}

func (s *Snapshotter) getLeafPartitions(ctx context.Context, conn pq.Connection, table publication.Table) ([]physicalTable, bool, error) {
	relationQuery := fmt.Sprintf("SELECT relkind FROM pg_class WHERE oid = to_regclass('%s.%s')", table.Schema, table.Name)
	results, err := s.execQuery(ctx, conn, relationQuery)
	if err != nil {
		return nil, false, errors.Wrap(err, "inspect table relation kind")
	}
	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		return nil, false, fmt.Errorf("table %s.%s does not exist", table.Schema, table.Name)
	}
	if string(results[0].Rows[0][0]) != "p" {
		return nil, false, nil
	}

	// pg_inherits instead of pg_partition_tree: the latter needs PostgreSQL 12+.
	// quote_ident: leaf names come from the catalog and are spliced into SQL as-is.
	partitionQuery := fmt.Sprintf(`
		WITH RECURSIVE tree AS (
			SELECT to_regclass('%s.%s')::oid AS relid
			UNION ALL
			SELECT i.inhrelid FROM pg_inherits i JOIN tree t ON i.inhparent = t.relid
		)
		SELECT quote_ident(n.nspname), quote_ident(c.relname)
		FROM tree
		JOIN pg_class c ON c.oid = tree.relid
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE c.relkind <> 'p'
		ORDER BY 1, 2
	`, table.Schema, table.Name)
	results, err = s.execQuery(ctx, conn, partitionQuery)
	if err != nil {
		return nil, true, errors.Wrap(err, "discover leaf partitions")
	}

	partitions := make([]physicalTable, 0)
	if len(results) > 0 {
		for _, row := range results[0].Rows {
			if len(row) < 2 {
				continue
			}
			partitions = append(partitions, physicalTable{Schema: string(row[0]), Name: string(row[1])})
		}
	}
	return partitions, true, nil
}

// createChunksWithStrategyConn creates chunks using the user-specified strategy with given connection
func (s *Snapshotter) createChunksWithStrategyConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table, strategy publication.SnapshotPartitionStrategy) []*Chunk {
	logger.Info("[chunk] using user-specified partition strategy",
		"table", table.Name,
		"strategy", string(strategy))

	switch strategy {
	case publication.SnapshotPartitionStrategyIntegerRange:
		pkColumn, ok, err := s.getSingleIntegerPrimaryKey(ctx, table)
		if err != nil {
			logger.Warn("[chunk] failed to inspect primary key for integer_range strategy",
				"table", table.Name, "error", err)
			return s.createOffsetChunksWithConn(ctx, conn, slotName, table)
		}
		if !ok {
			logger.Warn("[chunk] integer_range strategy requested but no single integer PK found, falling back to CTID",
				"table", table.Name)
			return s.createCTIDBlockChunksWithConn(ctx, conn, slotName, table)
		}
		if rangeChunks := s.createRangeChunksWithConn(ctx, conn, slotName, table, pkColumn); len(rangeChunks) > 0 {
			return rangeChunks
		}
		logger.Warn("[chunk] integer_range failed, falling back to CTID", "table", table.Name)
		return s.createCTIDBlockChunksWithConn(ctx, conn, slotName, table)

	case publication.SnapshotPartitionStrategyCTIDBlock:
		if ctidChunks := s.createCTIDBlockChunksWithConn(ctx, conn, slotName, table); len(ctidChunks) > 0 {
			return ctidChunks
		}
		logger.Warn("[chunk] ctid_block strategy failed, falling back to OFFSET", "table", table.Name)
		return s.createOffsetChunksWithConn(ctx, conn, slotName, table)

	case publication.SnapshotPartitionStrategyOffset:
		return s.createOffsetChunksWithConn(ctx, conn, slotName, table)

	case publication.SnapshotPartitionStrategyAuto:
		fallthrough
	default:
		logger.Warn("[chunk] unknown partition strategy, using auto-detect",
			"table", table.Name, "strategy", string(strategy))
		return s.createChunksAutoDetectConn(ctx, conn, slotName, table)
	}
}

// createChunksAutoDetectConn auto-detects the best strategy based on PK type with given connection
func (s *Snapshotter) createChunksAutoDetectConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table) []*Chunk {
	// Strategy 1: Single integer PK - use range partitioning (fastest for sequential integer PKs)
	pkColumn, ok, err := s.getSingleIntegerPrimaryKey(ctx, table)
	if err != nil {
		logger.Warn("[chunk] failed to inspect primary key", "table", table.Name, "error", err)
	}

	if ok {
		if rangeChunks := s.createRangeChunksWithConn(ctx, conn, slotName, table, pkColumn); len(rangeChunks) > 0 {
			if s.shouldFallbackSparseIntegerRange(ctx, conn, table, rangeChunks) {
				logger.Warn("[chunk] integer_range would create excessive chunks for sparse PK, falling back to CTID",
					"table", table.Name,
					"numChunks", len(rangeChunks),
					"chunkSize", s.config.ChunkSize,
				)
			} else {
				return rangeChunks
			}
		} else {
			logger.Warn("[chunk] range chunking unavailable, trying CTID", "table", table.Name)
		}
	}

	// Strategy 2: CTID block partitioning (works for any table, very fast)
	if ctidChunks := s.createCTIDBlockChunksWithConn(ctx, conn, slotName, table); len(ctidChunks) > 0 {
		return ctidChunks
	}

	// Strategy 3: Fallback to offset-based (slow but always works)
	logger.Warn("[chunk] CTID partitioning unavailable, falling back to OFFSET", "table", table.Name)
	return s.createOffsetChunksWithConn(ctx, conn, slotName, table)
}

// shouldFallbackSparseIntegerRange returns true when auto integer_range would create far more
// chunks than row count justifies (sparse / hash-like PK spans).
func (s *Snapshotter) shouldFallbackSparseIntegerRange(ctx context.Context, conn pq.Connection, table publication.Table, rangeChunks []*Chunk) bool {
	if len(rangeChunks) == 0 || rangeChunks[0].RangeStart == nil {
		return false
	}

	rowCount, err := s.getTableRawCountWithConn(ctx, conn, table.Schema, table.Name, table.QueryCondition)
	if err != nil {
		logger.Warn("[chunk] failed to read row count for sparse integer_range check",
			"table", table.Name, "error", err)
		return false
	}

	return integerRangeIsSparse(int64(len(rangeChunks)), rowCount, s.config.ChunkSize)
}

func (s *Snapshotter) createRangeChunksWithConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table, pkColumn string) []*Chunk {
	minValue, maxValue, ok, err := s.getPrimaryKeyBoundsWithConn(ctx, conn, table, pkColumn)
	if err != nil {
		logger.Warn("[chunk] failed to read primary key bounds", "table", table.Name, "error", err)
		return nil
	}

	if !ok {
		// Empty table, create single chunk to keep accounting simple
		return []*Chunk{
			{
				SlotName:          slotName,
				TableSchema:       table.Schema,
				TableName:         table.Name,
				TableColumns:      table.Columns,
				ChunkIndex:        0,
				ChunkStart:        0,
				ChunkSize:         s.config.ChunkSize,
				Status:            ChunkStatusPending,
				PartitionStrategy: PartitionStrategyIntegerRange,
			},
		}
	}

	chunkSize := s.config.ChunkSize
	numChunks := integerRangeChunkCount(minValue, maxValue, chunkSize)
	chunks := make([]*Chunk, 0, numChunks)

	for i := int64(0); i < numChunks; i++ {
		rangeStart := minValue + (i * chunkSize)
		rangeEnd := rangeStart + chunkSize - 1
		if rangeEnd > maxValue {
			rangeEnd = maxValue
		}

		startValue := rangeStart
		endValue := rangeEnd

		chunk := &Chunk{
			SlotName:          slotName,
			TableSchema:       table.Schema,
			TableName:         table.Name,
			TableColumns:      table.Columns,
			ChunkIndex:        int(i),
			ChunkStart:        i * chunkSize,
			ChunkSize:         chunkSize,
			Status:            ChunkStatusPending,
			PartitionStrategy: PartitionStrategyIntegerRange,
			RangeStart:        &startValue,
			RangeEnd:          &endValue,
		}
		chunks = append(chunks, chunk)
	}

	logger.Info("[chunk] range chunks created",
		"table", table.Name,
		"chunkSize", chunkSize,
		"numChunks", numChunks,
		"rangeMin", minValue,
		"rangeMax", maxValue,
	)
	return chunks
}

// integerRangeChunkCount is the chunk count formula for integer_range partitioning:
// ceil((max-min+1) / chunkSize). Sparse PKs (large max-min, few rows) explode chunk count.
func integerRangeChunkCount(minValue, maxValue, chunkSize int64) int64 {
	totalRange := (maxValue - minValue) + 1
	return (totalRange + chunkSize - 1) / chunkSize
}

// integerRangeIsSparse is true when PK-span chunk count is more than 2x the chunks
// needed for the same rowCount at chunkSize (auto-detect then prefers ctid_block).
func integerRangeIsSparse(numChunks, rowCount, chunkSize int64) bool {
	if numChunks <= 0 || rowCount <= 0 || chunkSize <= 0 {
		return false
	}
	idealChunks := (rowCount + chunkSize - 1) / chunkSize
	threshold := idealChunks * 2
	if threshold < 1 {
		threshold = 1
	}
	return numChunks > threshold
}

// createCTIDBlockChunksWithConn creates chunks based on PostgreSQL physical block locations
func (s *Snapshotter) createCTIDBlockChunksWithConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table) []*Chunk {
	// Get total blocks in table using the provided connection
	// When using snapshot connection, this sees the same data that workers will process
	query := fmt.Sprintf(
		"SELECT COALESCE((pg_relation_size(to_regclass('%s.%s')) / current_setting('block_size')::int)::bigint, 0)",
		table.Schema, table.Name,
	)

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		logger.Warn("[chunk] failed to get block count", "table", table.Name, "error", err)
		return nil
	}

	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		return nil
	}

	totalBlocks, err := strconv.ParseInt(string(results[0].Rows[0][0]), 10, 64)
	if err != nil {
		logger.Warn("[chunk] failed to parse block count", "table", table.Name, "error", err)
		return nil
	}

	// Empty table - create single chunk
	if totalBlocks == 0 {
		return []*Chunk{{
			SlotName:          slotName,
			TableSchema:       table.Schema,
			TableName:         table.Name,
			ChunkIndex:        0,
			ChunkStart:        0,
			ChunkSize:         s.config.ChunkSize,
			Status:            ChunkStatusPending,
			PartitionStrategy: PartitionStrategyCTIDBlock,
		}}
	}

	// Estimate rows per block to calculate blocks per chunk
	estimatedRowsPerBlock := s.estimateRowsPerBlockWithConn(ctx, conn, table)
	if estimatedRowsPerBlock < 1 {
		estimatedRowsPerBlock = 100 // Safe default
	}

	blocksPerChunk := s.config.ChunkSize / estimatedRowsPerBlock
	if blocksPerChunk < 1 {
		blocksPerChunk = 1
	}

	numChunks := (totalBlocks + blocksPerChunk - 1) / blocksPerChunk
	chunks := make([]*Chunk, 0, numChunks)

	for i := int64(0); i < numChunks; i++ {
		blockStart := i * blocksPerChunk
		blockEnd := blockStart + blocksPerChunk
		isLastChunk := (i == numChunks-1)

		// For the last chunk, we set BlockEnd to nil to avoid missing rows
		// that were added between metadata creation and snapshot export.
		// Query will be: ctid >= '(blockStart,0)'::tid (no upper bound)
		var blockEndPtr *int64
		if !isLastChunk {
			if blockEnd > totalBlocks {
				blockEnd = totalBlocks
			}
			blockEndPtr = &blockEnd
		}
		// For last chunk, blockEndPtr remains nil

		chunk := &Chunk{
			SlotName:          slotName,
			TableSchema:       table.Schema,
			TableName:         table.Name,
			TableColumns:      table.Columns,
			ChunkIndex:        int(i),
			ChunkStart:        blockStart, // Store block start for ordering
			ChunkSize:         s.config.ChunkSize,
			Status:            ChunkStatusPending,
			PartitionStrategy: PartitionStrategyCTIDBlock,
			BlockStart:        &blockStart,
			BlockEnd:          blockEndPtr,
			IsLastChunk:       isLastChunk,
		}
		chunks = append(chunks, chunk)
	}

	logger.Info("[chunk] CTID block chunks created",
		"table", table.Name,
		"totalBlocks", totalBlocks,
		"blocksPerChunk", blocksPerChunk,
		"numChunks", len(chunks),
		"estimatedRowsPerBlock", estimatedRowsPerBlock,
		"lastChunkHasNoUpperBound", true,
	)
	return chunks
}

// estimateRowsPerBlockWithConn estimates average rows per block using specified connection
func (s *Snapshotter) estimateRowsPerBlockWithConn(ctx context.Context, conn pq.Connection, table publication.Table) int64 {
	query := fmt.Sprintf(`
		SELECT CASE 
			WHEN relpages > 0 THEN (reltuples / relpages)::bigint
			ELSE 100
		END
		FROM pg_class
		WHERE oid = '%s.%s'::regclass
	`, table.Schema, table.Name)

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		return 100 // Default estimate
	}

	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		return 100
	}

	rowsPerBlock, err := strconv.ParseInt(string(results[0].Rows[0][0]), 10, 64)
	if err != nil || rowsPerBlock < 1 {
		return 100
	}

	return rowsPerBlock
}

func (s *Snapshotter) createOffsetChunksWithConn(ctx context.Context, conn pq.Connection, slotName string, table publication.Table) []*Chunk {
	rowCount, err := s.getTableRawCountWithConn(ctx, conn, table.Schema, table.Name, table.QueryCondition)
	if err != nil {
		logger.Warn("[chunk] failed to estimate row count, using single chunk", "table", table.Name, "error", err)
		rowCount = 0
	}

	chunkSize := s.config.ChunkSize

	// Empty or unknown table: single chunk
	if rowCount == 0 {
		return []*Chunk{
			{
				SlotName:          slotName,
				TableSchema:       table.Schema,
				TableName:         table.Name,
				ChunkIndex:        0,
				ChunkStart:        0,
				ChunkSize:         chunkSize,
				Status:            ChunkStatusPending,
				PartitionStrategy: PartitionStrategyOffset,
			},
		}
	}

	// Calculate number of chunks (ceiling division)
	numChunks := (rowCount + chunkSize - 1) / chunkSize
	chunks := make([]*Chunk, 0, numChunks)

	for i := int64(0); i < numChunks; i++ {
		// Last chunk may have fewer rows (handles estimate vs actual difference)
		chunk := &Chunk{
			SlotName:          slotName,
			TableSchema:       table.Schema,
			TableName:         table.Name,
			TableColumns:      table.Columns,
			ChunkIndex:        int(i),
			ChunkStart:        i * chunkSize,
			ChunkSize:         chunkSize,
			Status:            ChunkStatusPending,
			PartitionStrategy: PartitionStrategyOffset,
		}
		chunks = append(chunks, chunk)
	}

	logger.Info("[chunk] offset chunks created", "table", table.Name, "rowCount", rowCount, "chunkSize", chunkSize, "numChunks", numChunks)
	return chunks
}

func (s *Snapshotter) getPrimaryKeyColumnsDetailed(ctx context.Context, conn pq.Connection, table publication.Table) ([]primaryKeyColumn, error) {
	query := fmt.Sprintf(`
		SELECT a.attname, format_type(a.atttypid, a.atttypmod)
		FROM pg_index i
		JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
		WHERE i.indrelid = '%s.%s'::regclass AND i.indisprimary
		ORDER BY a.attnum
	`, table.Schema, table.Name)

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		return nil, errors.Wrap(err, "query primary key")
	}

	if len(results) == 0 || len(results[0].Rows) == 0 {
		return nil, nil
	}

	var columns []primaryKeyColumn
	for _, row := range results[0].Rows {
		if len(row) < 2 {
			continue
		}
		columns = append(columns, primaryKeyColumn{
			Name:     string(row[0]),
			DataType: strings.ToLower(string(row[1])),
		})
	}
	return columns, nil
}

func (s *Snapshotter) getSingleIntegerPrimaryKey(ctx context.Context, table publication.Table) (string, bool, error) {
	columns, err := s.getPrimaryKeyColumnsDetailed(ctx, s.metadataConn, table)
	if err != nil {
		return "", false, err
	}

	if len(columns) != 1 {
		return "", false, nil
	}

	if !isIntegerType(columns[0].DataType) {
		return "", false, nil
	}

	return columns[0].Name, true, nil
}

func isIntegerType(dataType string) bool {
	switch dataType {
	case "smallint", "integer", "bigint", "int2", "int4", "int8":
		return true
	default:
		return false
	}
}

func (s *Snapshotter) getPrimaryKeyBoundsWithConn(ctx context.Context, conn pq.Connection, table publication.Table, pkColumn string) (int64, int64, bool, error) {
	query := s.buildPrimaryKeyBoundsQuery(table, pkColumn)

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		return 0, 0, false, errors.Wrap(err, "query primary key bounds")
	}

	if len(results) == 0 || len(results[0].Rows) == 0 {
		return 0, 0, false, nil
	}

	row := results[0].Rows[0]
	if len(row) < 2 || row[0] == nil || row[1] == nil {
		return 0, 0, false, nil
	}

	minValue, err := strconv.ParseInt(string(row[0]), 10, 64)
	if err != nil {
		return 0, 0, false, errors.Wrap(err, "parse min value")
	}

	maxValue, err := strconv.ParseInt(string(row[1]), 10, 64)
	if err != nil {
		return 0, 0, false, errors.Wrap(err, "parse max value")
	}

	return minValue, maxValue, true, nil
}

func (s *Snapshotter) buildPrimaryKeyBoundsQuery(table publication.Table, pkColumn string) string {
	query := fmt.Sprintf(`
		SELECT MIN(%s)::bigint AS min_value, MAX(%s)::bigint AS max_value
		FROM %s
	`, pkColumn, pkColumn, s.sizingFrom(table.Schema, table.Name))
	queryCondition := table.QueryCondition
	if queryCondition == "" {
		queryCondition = s.getQueryCondition(table.Schema, table.Name)
	}
	if queryCondition != "" {
		query += " WHERE (" + queryCondition + ")"
	}
	return query
}

// parseRow converts PostgreSQL row data to map with proper type conversion
func (s *Snapshotter) parseRow(fields []pgconn.FieldDescription, row [][]byte) map[string]any {
	rowData := make(map[string]any, len(fields))

	for i, field := range fields {
		if i >= len(row) {
			break
		}

		columnName := field.Name
		columnValue := row[i]

		if columnValue == nil {
			rowData[columnName] = nil
			continue
		}

		// Convert to appropriate type using pgtype
		val, err := s.decodeColumnData(columnValue, field.DataTypeOID)
		if err != nil {
			logger.Debug("[chunk] failed to decode column, using string", "column", columnName, "error", err)
			rowData[columnName] = string(columnValue)
			continue
		}

		rowData[columnName] = val
	}

	return rowData
}

// chunkBatchSize defines how many chunks to insert in a single batch INSERT
const chunkBatchSize = 1000

// saveChunksBatch saves multiple chunks to the database using batch INSERT for better performance.
// This is critical when there are 100k+ chunks - individual INSERTs would be too slow.
func (s *Snapshotter) saveChunksBatch(ctx context.Context, chunks []*Chunk) error {
	if len(chunks) == 0 {
		return nil
	}

	// Process chunks in batches
	for i := 0; i < len(chunks); i += chunkBatchSize {
		end := i + chunkBatchSize
		if end > len(chunks) {
			end = len(chunks)
		}
		batch := chunks[i:end]

		if err := s.insertChunkBatch(ctx, batch); err != nil {
			return errors.Wrap(err, fmt.Sprintf("insert chunk batch %d-%d", i, end))
		}
	}

	return nil
}

// insertChunkBatch inserts a batch of chunks using multi-row INSERT
func (s *Snapshotter) insertChunkBatch(ctx context.Context, chunks []*Chunk) error {
	return s.retryDBOperation(ctx, func() error {
		if len(chunks) == 0 {
			return nil
		}

		var valueStrings []string
		for _, chunk := range chunks {
			valueStrings = append(valueStrings, s.buildChunkValueString(chunk))
		}

		query := fmt.Sprintf(`
			INSERT INTO %s (
				slot_name, table_schema, table_name, physical_table_schema, physical_table_name, chunk_index,
				chunk_start, chunk_size, range_start, range_end,
				block_start, block_end, is_last_chunk, partition_strategy, status
			) VALUES %s
		`, chunksTableName, strings.Join(valueStrings, ","))

		_, err := s.execQuery(ctx, s.metadataConn, query)
		return err
	})
}

// buildChunkValueString builds a single VALUES(...) string for a chunk
func (s *Snapshotter) buildChunkValueString(chunk *Chunk) string {
	const NULL = "NULL"

	rangeStart := NULL
	if chunk.RangeStart != nil {
		rangeStart = fmt.Sprintf("%d", *chunk.RangeStart)
	}

	rangeEnd := NULL
	if chunk.RangeEnd != nil {
		rangeEnd = fmt.Sprintf("%d", *chunk.RangeEnd)
	}

	blockStart := NULL
	if chunk.BlockStart != nil {
		blockStart = fmt.Sprintf("%d", *chunk.BlockStart)
	}

	blockEnd := NULL
	if chunk.BlockEnd != nil {
		blockEnd = fmt.Sprintf("%d", *chunk.BlockEnd)
	}

	partitionStrategy := string(chunk.PartitionStrategy)
	if partitionStrategy == "" {
		partitionStrategy = string(PartitionStrategyOffset)
	}

	physicalTableSchema := "NULL"
	physicalTableName := "NULL"
	if chunk.PhysicalTableSchema != "" && chunk.PhysicalTableName != "" {
		physicalTableSchema = fmt.Sprintf("'%s'", chunk.PhysicalTableSchema)
		physicalTableName = fmt.Sprintf("'%s'", chunk.PhysicalTableName)
	}

	return fmt.Sprintf("('%s', '%s', '%s', %s, %s, %d, %d, %d, %s, %s, %s, %s, %t, '%s', '%s')",
		chunk.SlotName,
		chunk.TableSchema,
		chunk.TableName,
		physicalTableSchema,
		physicalTableName,
		chunk.ChunkIndex,
		chunk.ChunkStart,
		chunk.ChunkSize,
		rangeStart,
		rangeEnd,
		blockStart,
		blockEnd,
		chunk.IsLastChunk,
		partitionStrategy,
		string(chunk.Status),
	)
}

func (s *Snapshotter) getTableRawCountWithConn(ctx context.Context, conn pq.Connection, schema, table, queryCondition string) (int64, error) {
	if queryCondition == "" {
		queryCondition = s.getQueryCondition(schema, table)
	}

	// query := fmt.Sprintf("SELECT reltuples::bigint FROM pg_class WHERE oid = '%s.%s'::regclass", schema, table)
	query := fmt.Sprintf("SELECT COUNT(*) FROM %s", s.sizingFrom(schema, table))
	if queryCondition != "" {
		query += " WHERE (" + queryCondition + ")"
	}

	results, err := s.execQuery(ctx, conn, query)
	if err != nil {
		return 0, errors.Wrap(err, "table row count")
	}

	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		return 0, nil
	}

	countStr := string(results[0].Rows[0][0])
	if countStr == "" || countStr == "-1" {
		return 0, nil
	}

	var count int64
	if _, err := fmt.Sscanf(countStr, "%d", &count); err != nil {
		return 0, errors.Wrap(err, "parse row count")
	}

	return count, nil
}

// saveJob creates a new job (coordinator only, protected by advisory lock)
func (s *Snapshotter) saveJob(ctx context.Context, job *Job) error {
	return s.retryDBOperation(ctx, func() error {
		query := fmt.Sprintf(`
			INSERT INTO %s (
				slot_name, snapshot_id, snapshot_lsn, started_at, 
				completed, total_chunks, completed_chunks
			) VALUES ('%s', '%s', '%s', '%s', %t, %d, %d)
		`, jobTableName,
			job.SlotName,
			job.SnapshotID,
			job.SnapshotLSN.String(),
			job.StartedAt.Format(postgresTimestampFormat),
			job.Completed,
			job.TotalChunks,
			job.CompletedChunks,
		)

		if _, err := s.execQuery(ctx, s.metadataConn, query); err != nil {
			return errors.Wrap(err, "create job")
		}

		logger.Debug("[metadata] job created", "slotName", job.SlotName, "snapshotID", job.SnapshotID)
		return nil
	})
}

// tryAcquireCoordinatorLock attempts to acquire the PostgreSQL advisory lock for coordinator role
func (s *Snapshotter) tryAcquireCoordinatorLock(ctx context.Context, slotName string) (bool, error) {
	// Use PostgreSQL advisory lock
	// Hash the slot name to create a consistent lock ID
	lockID := hashString(slotName)

	query := fmt.Sprintf("SELECT pg_try_advisory_lock(%d)", lockID)
	results, err := s.execQuery(ctx, s.metadataConn, query)
	if err != nil {
		return false, errors.Wrap(err, "acquire coordinator lock")
	}

	if len(results) == 0 || len(results[0].Rows) == 0 || len(results[0].Rows[0]) == 0 {
		return false, errors.New("no lock result returned")
	}

	// PostgreSQL returns 't' for true, 'f' for false
	acquired := string(results[0].Rows[0][0]) == "t"
	return acquired, nil
}

// hashString creates a numeric hash for PostgreSQL advisory lock
func hashString(s string) int64 {
	var hash int64
	for i := 0; i < len(s); i++ {
		hash = hash*31 + int64(s[i])
	}
	// Keep positive
	if hash < 0 {
		hash = -hash
	}
	return hash
}
