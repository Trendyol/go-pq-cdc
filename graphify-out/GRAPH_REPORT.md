# Graph Report - go-pq-cdc  (2026-12-03)

## Corpus Check
- 221 files · ~163,742 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 9 file(s) not represented in the graph (top: (none) 7, .ini 2)

## Summary
- 2223 nodes · 9081 edges · 108 communities (98 shown, 10 thin omitted)
- Extraction: 89% EXTRACTED · 11% INFERRED · 0% AMBIGUOUS · INFERRED: 1021 edges (avg confidence: 0.85)
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `85ed3e2c`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- connector.go
- Metric
- newWireSlot
- NewConnector
- context.Context
- .Close
- Config
- newPostgresConn
- LSN
- standby1
- Data
- connector
- with
- postgres
- testing.T
- replica_test.go
- build.yml
- slot.Slot
- Chunk
- steps
- time.Time
- LSN
- Connector
- NewServer
- main_test.go
- .dispatchMessage
- captured_process_test.go
- with
- config.yml
- postgres
- postgres
- ListenerContext
- postgres-source
- linters
- ValidateQueryCondition
- test_connector.yaml
- Tables
- postgres
- postgres
- postgres
- postgres
- postgres
- postgres
- postgres
- postgres
- postgres
- go-pq-cdc-kafka
- go-pq-cdc-kafka
- postgres
- postgres
- .goreleaser.yml
- scrape_configs
- time.Duration
- connect
- debezium
- connect
- debezium
- postgres
- postgres
- providers
- postgres
- providers
- updates
- cadvisor
- services
- cadvisor
- console
- services
- console
- environment
- scrape_configs
- environment
- postgres-exporter
- verifySnapshot
- visibility-guard/lab.sh
- healthcheck
- grafana
- github.com/Trendyol/go-pq-cdc
- datasources
- healthcheck
- grafana
- datasources
- Online
- set-debezium-connector
- postgres-exporter
- set-debezium-connector
- replica-read/lab.sh
- format.Relation
- redpanda
- redpanda
- parseSnapshot
- range_chunks_sparse_test.go
- TestSnapshotPartitionedRootDeliversEveryRowOnce
- Operations
- Handler
- New
- Message
- Message
- init.sh
- Produce
- connection
- New
- NewInsert
- NewUpdate
- VisibilityFailMode
- StreamCommit
- .DecodeWithColumn

## God Nodes (most connected - your core abstractions)
1. `Config` - 134 edges
2. `Connection` - 130 edges
3. `LSN` - 128 edges
4. `NewConnector()` - 110 edges
5. `newPostgresConn()` - 89 edges
6. `pgExec()` - 72 edges
7. `stream` - 49 edges
8. `Metric` - 45 edges
9. `RestoreDB()` - 37 edges
10. `SetupTestDB()` - 36 edges

## Surprising Connections (you probably didn't know these)
- `startOnlineV1Connector()` --references--> `Connector`  [EXTRACTED]
  integration_test/online_snapshot_v1_test.go → connector.go
- `connector` --references--> `Config`  [EXTRACTED]
  connector.go → config/config.go
- `connector` --references--> `ListenerFunc`  [EXTRACTED]
  connector.go → pq/replication/stream.go
- `connector` --references--> `Streamer`  [EXTRACTED]
  connector.go → pq/replication/stream.go
- `NewConnectorWithConfigFile()` --calls--> `ReadConfigJSON()`  [EXTRACTED]
  connector.go → config/read.go

## Import Cycles
- None detected.

## Communities (108 total, 10 thin omitted)

### Community 0 - "connector.go"
Cohesion: 0.20
Nodes (3): StreamStop, liveEvent, DataColumn

### Community 1 - "Metric"
Cohesion: 0.05
Nodes (11): VisibilityGuardConfig, NewRegistry(), Metric, metric, openTransactionGate(), openReplicaGuard(), newVisibilityGuard(), openVisibilityGuard() (+3 more)

### Community 2 - "newWireSlot"
Cohesion: 0.12
Nodes (19): NewConnectionTemplate(), rejectConnectionPing(), TestConnectionClosesSocketWhenPingFails(), TestConnectionConnectAlreadyCanceled(), TestConnectionConnectCancelsRetryWait(), TestInfoDeadlineIncludesAdmissionWait(), TestMetricsStopsBeforeNextTick(), TestStatusQueryQuotesSlotLiteral() (+11 more)

### Community 3 - "NewConnector"
Cohesion: 0.12
Nodes (52): TestBasicFunctionality(), Book, CreateBooks(), TestConcurrentTxOrdering(), TestCopyProtocol(), readSlotLSNs(), TestHeartbeatAdvancesLSN(), TestHeartbeatMissingFromPublicationFails() (+44 more)

### Community 4 - "context.Context"
Cohesion: 0.06
Nodes (17): andCondition(), hashString(), TestAndCondition(), TestBuildChunkValueStringIncludesPhysicalPartition(), isInvalidSnapshotError(), isTransientError(), parseNullableInt64(), selectSnapshotColumns() (+9 more)

### Community 5 - ".Close"
Cohesion: 0.03
Nodes (33): initializeSnapshot(), initializeTimescaleDB(), NewConnectorWithConfigFile(), newSnapshotOnlyConnector(), main(), logIntegrationFixture(), postgresImageEvidence(), holdOnlineV1High() (+25 more)

### Community 6 - "Config"
Cohesion: 0.13
Nodes (14): Config, isEmpty(), TestValidateHeartbeatInPublication(), ExtensionSupport, HeartbeatConfig, LoggerConfig, MetricConfig, TestOnlineSnapshotIsOptInAndInitialOnly() (+6 more)

### Community 7 - "newPostgresConn"
Cohesion: 0.10
Nodes (65): NewConnector(), main(), main(), main(), main(), main(), main(), main() (+57 more)

### Community 8 - "LSN"
Cohesion: 0.08
Nodes (16): PrimaryKeepaliveMessage, outboxEvent, LSN, NewPrimaryKeepaliveMessage(), TestNewPrimaryKeepaliveMessage(), New(), AppendUint64(), handleReplicationConnectionTermination() (+8 more)

### Community 9 - "standby1"
Cohesion: 0.06
Nodes (43): primary, PGPASSWORD, POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test (+35 more)

### Community 10 - "Data"
Cohesion: 0.24
Nodes (8): Delete, NewDelete(), TestDelete_New(), NewData(), TestData_DecodeWithColumn(), TestNewData(), Data, DataColumns

### Community 12 - "with"
Cohesion: 0.05
Nodes (39): if, needs, permissions, runs-on, steps, GH_TOKEN, jobs, analysis (+31 more)

### Community 13 - "postgres"
Cohesion: 0.05
Nodes (38): context, dockerfile, postgres, resources, POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, build (+30 more)

### Community 14 - "testing.T"
Cohesion: 0.07
Nodes (81): TestSnapshotConfigValidateQueryCondition(), TestBasicFunctionalitySanityTest(), pgScalar(), TestSlotFailover(), TestSlotInfoReconnectsAfterBackendTermination(), TestShutdownBoundsAnInflightRequest(), NewMetric(), InitLogger() (+73 more)

### Community 15 - "replica_test.go"
Cohesion: 0.07
Nodes (51): connect(), main(), must(), gatedWithReplica(), lag(), standby(), TestGateGatesAgainWhenCommitLSNChangesUnderTheSameXid(), TestGateRejectsZeroCommitLSNWhenReplicasAreListed() (+43 more)

### Community 16 - "build.yml"
Cohesion: 0.06
Nodes (31): runs-on, steps, concurrency, cancel-in-progress, group, jobs, build, security-gates (+23 more)

### Community 17 - "slot.Slot"
Cohesion: 0.07
Nodes (23): replicationSlotPID(), decodePublicationInfoResult(), decodeTextColumnData(), decodeReplicaIdentitiesResult(), findActualIdentity(), formatReplicaIdentity(), mapReplicaIdentity(), qualifiedTableName() (+15 more)

### Community 18 - "Chunk"
Cohesion: 0.10
Nodes (14): Connection, quoteIdentifier(), ExecExistsQuery(), ExecSQL(), IndexExists(), TableExists(), cloneStringSlice(), isIntegerType() (+6 more)

### Community 19 - "steps"
Cohesion: 0.07
Nodes (29): concurrency, cancel-in-progress, group, POSTGRES_VERSION, runs-on, steps, strategy, jobs (+21 more)

### Community 20 - "time.Time"
Cohesion: 0.14
Nodes (13): pollReplica(), TestReplicaCachedAge(), waitReplayed(), worstWaitError(), timeToPgTime(), backoff(), pgTimeToTime(), TestPgTimeConversions() (+5 more)

### Community 21 - "LSN"
Cohesion: 0.20
Nodes (11): Begin, NewBegin(), TestBegin_decode(), TestNewBegin(), NewCommit(), TestCommit_decode(), TestNewCommit(), TestNewStreamCommit() (+3 more)

### Community 22 - "Connector"
Cohesion: 0.18
Nodes (3): isClosed(), Connector, stopOnlineV1Connector()

### Community 23 - "NewServer"
Cohesion: 0.15
Nodes (5): server, SlotInfoProvider, NewServer(), TestConcurrentShutdownIsIdempotent(), prometheusRegistry

### Community 24 - "main_test.go"
Cohesion: 0.09
Nodes (16): TestVisibilityGuardConfig(), TestVisibilityGuardReplicasConfig(), ReadConfigJSON(), ReadConfigYAML(), TestSlotInfoTimeoutDecoding(), TestSlotInfoTimeoutDefaults(), allowReplicationConnections(), containerRequest() (+8 more)

### Community 25 - ".dispatchMessage"
Cohesion: 0.16
Nodes (8): TestMessageBufferFlushStopsWhenContextIsCanceled(), TestDispatchStampsXidAndCommitLSNOnNonStreamingAndStreamingPaths(), messageXid(), Message, messageBuffer, streamAbortHarness, streamTxBuffer, subXact

### Community 26 - "captured_process_test.go"
Cohesion: 0.27
Nodes (5): newBlockedCapturedProcess(), startCapturedTestProcess(), TestCapturedProcessEarlyStopReapsWithoutReadiness(), TestCapturedProcessTimeoutJoinsBeforeDiagnostics(), capturedTestProcess

### Community 27 - "with"
Cohesion: 0.09
Nodes (22): GITHUB_TOKEN, jobs, release, name, on, push, permissions, contents (+14 more)

### Community 28 - "config.yml"
Cohesion: 0.09
Nodes (21): database, debugMode, host, logger, level, metric, port, password (+13 more)

### Community 29 - "postgres"
Cohesion: 0.09
Nodes (21): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+13 more)

### Community 30 - "postgres"
Cohesion: 0.09
Nodes (21): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+13 more)

### Community 31 - "ListenerContext"
Cohesion: 0.10
Nodes (20): handleMessage(), handleSnapshot(), Handler(), handler(), handler(), Handler(), Handler(), Handler() (+12 more)

### Community 32 - "postgres-source"
Cohesion: 0.13
Nodes (18): POSTGRES_DB, POSTGRES_HOST_AUTH_METHOD, POSTGRES_PASSWORD, POSTGRES_USER, command, environment, image, network_mode (+10 more)

### Community 33 - "linters"
Cohesion: 0.11
Nodes (18): rules, formatters, enable, lines, excludes, linters, default, enable (+10 more)

### Community 34 - "ValidateQueryCondition"
Cohesion: 0.29
Nodes (5): TestSnapshotConfigID(), TestPublicationColumnListValidation(), TestValidateQueryCondition(), ValidateQueryCondition(), TestTableValidateReplicaIdentityIndex()

### Community 35 - "test_connector.yaml"
Cohesion: 0.11
Nodes (17): database, debugMode, logger, level, metric, port, password, publication (+9 more)

### Community 36 - "Tables"
Cohesion: 0.18
Nodes (8): TestGetSnapshotTables(), TestMergePublicationTableConfig(), TestQueryConditionPropagation(), TestValidateSnapshotSubset(), identityOnlyTables(), TestIdentityOnlyTables(), TestTablesContains(), TestTablesDiffReplicaIdentityIndex()

### Community 37 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 38 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 39 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 40 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 41 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 42 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 43 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 44 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 45 - "postgres"
Cohesion: 0.12
Nodes (16): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+8 more)

### Community 46 - "go-pq-cdc-kafka"
Cohesion: 0.12
Nodes (16): context, dockerfile, deploy, resources, build, deploy, networks, ports (+8 more)

### Community 47 - "go-pq-cdc-kafka"
Cohesion: 0.12
Nodes (16): context, dockerfile, deploy, resources, build, deploy, expose, networks (+8 more)

### Community 48 - "postgres"
Cohesion: 0.12
Nodes (15): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+7 more)

### Community 49 - "postgres"
Cohesion: 0.12
Nodes (15): POSTGRES_DB, POSTGRES_PASSWORD, POSTGRES_USER, interval, retries, test, timeout, command (+7 more)

### Community 50 - ".goreleaser.yml"
Cohesion: 0.13
Nodes (14): before, hooks, builds, skip, changelog, filters, sort, use (+6 more)

### Community 51 - "scrape_configs"
Cohesion: 0.14
Nodes (13): names, port, refresh_interval, type, global, evaluation_interval, scrape_interval, scrape_configs (+5 more)

### Community 52 - "time.Duration"
Cohesion: 0.15
Nodes (13): nextOnlineV1Event(), nextOnlineV1EventMatching(), onlineV1Completed(), onlineV1EventIndex(), onlineV1Integer(), onlineV1ReplicationSession(), onlineV1SlotActive(), requireOnlineV1SnapshotRow() (+5 more)

### Community 53 - "connect"
Cohesion: 0.15
Nodes (13): container_name, depends_on, environment, hostname, image, networks, ports, CONNECT_BOOTSTRAP_SERVERS (+5 more)

### Community 54 - "debezium"
Cohesion: 0.17
Nodes (13): container_name, depends_on, hostname, image, networks, ports, restart, postgres (+5 more)

### Community 55 - "connect"
Cohesion: 0.15
Nodes (13): container_name, depends_on, environment, hostname, image, networks, ports, CONNECT_BOOTSTRAP_SERVERS (+5 more)

### Community 56 - "debezium"
Cohesion: 0.17
Nodes (13): container_name, depends_on, hostname, image, networks, ports, restart, postgres (+5 more)

### Community 57 - "postgres"
Cohesion: 0.15
Nodes (12): POSTGRES_DB, POSTGRES_HOST_AUTH_METHOD, POSTGRES_PASSWORD, POSTGRES_USER, command, environment, image, network_mode (+4 more)

### Community 58 - "postgres"
Cohesion: 0.17
Nodes (12): POSTGRES_DB, POSTGRES_HOST_AUTH_METHOD, POSTGRES_PASSWORD, POSTGRES_USER, command, environment, image, networks (+4 more)

### Community 59 - "providers"
Cohesion: 0.17
Nodes (11): apiVersion, foldersFromFilesStructure, path, providers, allowUiUpdates, disableDeletion, name, options (+3 more)

### Community 60 - "postgres"
Cohesion: 0.17
Nodes (12): POSTGRES_DB, POSTGRES_HOST_AUTH_METHOD, POSTGRES_PASSWORD, POSTGRES_USER, command, environment, image, networks (+4 more)

### Community 61 - "providers"
Cohesion: 0.17
Nodes (11): apiVersion, foldersFromFilesStructure, path, providers, allowUiUpdates, disableDeletion, name, options (+3 more)

### Community 62 - "updates"
Cohesion: 0.17
Nodes (11): dependency-name, prefix, interval, updates, allow, commit-message, directory, open-pull-requests-limit (+3 more)

### Community 63 - "cadvisor"
Cohesion: 0.18
Nodes (11): command, container_name, depends_on, devices, image, networks, ports, privileged (+3 more)

### Community 64 - "services"
Cohesion: 0.20
Nodes (9): driver, networks, cdc_net, image, networks, ports, volumes, services (+1 more)

### Community 65 - "cadvisor"
Cohesion: 0.20
Nodes (10): container_name, depends_on, devices, image, networks, ports, privileged, restart (+2 more)

### Community 66 - "console"
Cohesion: 0.20
Nodes (10): command, depends_on, entrypoint, environment, image, networks, ports, CONFIG_FILEPATH (+2 more)

### Community 67 - "services"
Cohesion: 0.20
Nodes (9): driver, networks, cdc_net, image, networks, ports, volumes, services (+1 more)

### Community 68 - "console"
Cohesion: 0.20
Nodes (10): command, depends_on, entrypoint, environment, image, networks, ports, CONFIG_FILEPATH (+2 more)

### Community 69 - "environment"
Cohesion: 0.22
Nodes (9): environment, BOOTSTRAP_SERVERS, CONFIG_STORAGE_TOPIC, ENABLE_DEBEZIUM_SCRIPTING, GROUP_ID, KEY_CONVERTER, OFFSET_STORAGE_TOPIC, STATUS_STORAGE_TOPIC (+1 more)

### Community 70 - "scrape_configs"
Cohesion: 0.22
Nodes (8): global, evaluation_interval, scrape_interval, scrape_configs, job_name, metrics_path, static_configs, targets

### Community 71 - "environment"
Cohesion: 0.22
Nodes (9): environment, BOOTSTRAP_SERVERS, CONFIG_STORAGE_TOPIC, ENABLE_DEBEZIUM_SCRIPTING, GROUP_ID, KEY_CONVERTER, OFFSET_STORAGE_TOPIC, STATUS_STORAGE_TOPIC (+1 more)

### Community 72 - "postgres-exporter"
Cohesion: 0.22
Nodes (9): prometheus, DATA_SOURCE_NAME, depends_on, environment, image, networks, ports, condition (+1 more)

### Community 73 - "verifySnapshot"
Cohesion: 0.28
Nodes (8): fatal(), main(), openDatabase(), simulateCDC(), validateSnapshotMetadata(), verifyPartitionRows(), verifySnapshot(), snapshotMetadata

### Community 74 - "visibility-guard/lab.sh"
Cohesion: 0.53
Nodes (8): freeze(), insert(), psql(), release(), lab.sh script, start(), stop(), waitlog()

### Community 75 - "healthcheck"
Cohesion: 0.46
Nodes (8): healthcheck, interval, retries, start_period, test, timeout, healthcheck, healthcheck

### Community 76 - "grafana"
Cohesion: 0.25
Nodes (8): container_name, depends_on, image, networks, ports, restart, volumes, grafana

### Community 77 - "github.com/Trendyol/go-pq-cdc"
Cohesion: 0.25
Nodes (8): github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka, github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka, basic-snapshot-with-scaling, github.com/Trendyol/go-pq-cdc, github.com/Trendyol/go-pq-cdc/example/postgresql, github.com/Trendyol/go-pq-cdc/example/simple-file-config, github.com/Trendyol/go-pq-cdc/example/streaming-transactions, github.com/Trendyol/go-pq-cdc/integration

### Community 78 - "datasources"
Cohesion: 0.25
Nodes (7): apiVersion, datasources, access, isDefault, name, type, url

### Community 79 - "healthcheck"
Cohesion: 0.50
Nodes (8): healthcheck, interval, retries, start_period, test, timeout, healthcheck, healthcheck

### Community 80 - "grafana"
Cohesion: 0.25
Nodes (8): container_name, depends_on, image, networks, ports, restart, volumes, grafana

### Community 81 - "datasources"
Cohesion: 0.25
Nodes (7): apiVersion, datasources, access, isDefault, name, type, url

### Community 82 - "Online"
Cohesion: 0.09
Nodes (12): isOnlineControlRow(), newOnlineWindow(), onlineKey(), NewDecoderCache(), onlineUpdated(), OpenOnline(), onlineWindow, streamOnline (+4 more)

### Community 83 - "set-debezium-connector"
Cohesion: 0.29
Nodes (7): condition, debezium, set-debezium-connector, depends_on, entrypoint, image, networks

### Community 84 - "postgres-exporter"
Cohesion: 0.29
Nodes (7): DATA_SOURCE_NAME, depends_on, environment, image, networks, ports, postgres-exporter

### Community 85 - "set-debezium-connector"
Cohesion: 0.29
Nodes (7): condition, debezium, set-debezium-connector, depends_on, entrypoint, image, networks

### Community 86 - "replica-read/lab.sh"
Cohesion: 0.57
Nodes (6): psql(), lab.sh script, show(), start(), stop(), waitlog()

### Community 87 - "format.Relation"
Cohesion: 0.31
Nodes (6): Truncate, decodeString(), NewRelation(), TestRelation_New(), NewTruncate(), TestTruncate_New()

### Community 88 - "redpanda"
Cohesion: 0.33
Nodes (6): command, image, networks, ports, volumes, redpanda

### Community 89 - "redpanda"
Cohesion: 0.33
Nodes (6): command, image, networks, ports, volumes, redpanda

### Community 90 - "parseSnapshot"
Cohesion: 0.29
Nodes (6): parseSnapshot(), parseXid(), TestParseSnapshotMalformed(), TestSnapshotVisible(), xidPrecedes(), pgSnapshot

### Community 91 - "range_chunks_sparse_test.go"
Cohesion: 0.40
Nodes (5): integerRangeChunkCount(), integerRangeIsSparse(), TestIntegerRangeChunkCount_SameRowCountDifferentSpan(), TestIntegerRangeChunkCount_TableDriven(), TestIntegerRangeIsSparse()

### Community 92 - "TestSnapshotPartitionedRootDeliversEveryRowOnce"
Cohesion: 0.47
Nodes (6): keysOf(), newSnapshotRows(), partitionedRootConfig(), partitionedRootFixture(), TestSnapshotPartitionedRootCompletesWhenLeafDropped(), TestSnapshotPartitionedRootDeliversEveryRowOnce()

### Community 95 - "New"
Cohesion: 0.17
Nodes (12): StreamAbort, StreamStart, Type, NewStreamAbort(), NewStreamStart(), TestNewStreamAbort(), TestNewStreamStart(), New() (+4 more)

### Community 99 - "Produce"
Cohesion: 0.40
Nodes (5): Exec(), FilteredMapper(), main(), Produce(), Message

### Community 101 - "New"
Cohesion: 0.33
Nodes (6): TestPublicationColumnListCreateAndInfo(), TestPublicationForAllTablesEmptyIncludedTables(), TestPublicationForAllTablesEmptyThenAddTables(), TestPublicationForAllTablesWithTables(), TestPublicationPartitionedCreateAndInfo(), New()

### Community 102 - "NewInsert"
Cohesion: 0.67
Nodes (3): Insert, NewInsert(), TestInsert_New()

### Community 103 - "NewUpdate"
Cohesion: 0.67
Nodes (3): Update, NewUpdate(), TestUpdate_New()

### Community 104 - "VisibilityFailMode"
Cohesion: 0.67
Nodes (3): VisibilityFailMode, main(), run()

## Knowledge Gaps
- **7 isolated node(s):** `github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka`, `github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka`, `basic-snapshot-with-scaling`, `github.com/Trendyol/go-pq-cdc/example/postgresql`, `github.com/Trendyol/go-pq-cdc/example/simple-file-config` (+2 more)
  These have ≤1 connection - possible missing edges. (Counts symbols only; 659 node(s) total have ≤1 connection when file, concept and rationale nodes are included.)
- **10 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `Config` connect `Config` to `connector.go`, `Metric`, `NewConnector`, `Tables`, `.Close`, `newPostgresConn`, `VisibilityFailMode`, `LSN`, `connector`, `testing.T`, `replica_test.go`, `Online`, `time.Duration`, `Connector`, `NewServer`, `main_test.go`, `TestSnapshotPartitionedRootDeliversEveryRowOnce`?**
  _High betweenness centrality (0.038) - this node is a cross-community bridge._
- **What connects `github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka`, `github.com/Trendyol/go-pq-cdc/benchmark/go-pq-cdc-kafka`, `basic-snapshot-with-scaling` to the rest of the system?**
  _7 weakly-connected nodes found - possible missing edges._
- **Should `Metric` be split into smaller, more focused modules?**
  _Cohesion score 0.04839439167797377 - nodes in this community are weakly interconnected._
- **Why does `LSN` connect `LSN` to `connector.go`, `Metric`, `NewConnector`, `context.Context`, `.Close`, `newPostgresConn`, `Data`, `testing.T`, `replica_test.go`, `slot.Slot`, `time.Time`, `LSN`, `main_test.go`, `.dispatchMessage`, `ListenerContext`, `time.Duration`, `NewInsert`, `NewUpdate`, `StreamCommit`?**
  _High betweenness centrality (0.027) - this node is a cross-community bridge._
- **Should `newWireSlot` be split into smaller, more focused modules?**
  _Cohesion score 0.11688311688311688 - nodes in this community are weakly interconnected._
- **Why does `Connection` connect `Chunk` to `connector.go`, `Metric`, `newWireSlot`, `NewConnector`, `connection`, `.Close`, `Config`, `newPostgresConn`, `LSN`, `New`, `context.Context`, `testing.T`, `replica_test.go`, `slot.Slot`, `main_test.go`?**
  _High betweenness centrality (0.024) - this node is a cross-community bridge._
- **Should `NewConnector` be split into smaller, more focused modules?**
  _Cohesion score 0.11623376623376623 - nodes in this community are weakly interconnected._