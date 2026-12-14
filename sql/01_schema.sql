-- Gateway API HTTP analytics: ClickHouse schema (v1.1)
--
-- Placeholders / prerequisites
--   1. ClickHouse cluster macros: {cluster}, {shard}, {replica}.
--   2. Cluster name used by Distributed tables is the same {cluster} macro.
--      The cluster must have internal_replication = true.
--   3. Keeper/ZooKeeper is available for the Replicated* engines.
--   4. A storage policy named 'hot_cold' exists on every node:
--        hot  -> local NVMe/SSD
--        cold -> S3 (or another object store) disk
--      Only the detail table uses the cold volume. Rollups stay on local disks.
--   5. Kafka broker/TLS/SASL settings below are examples. Replace before running.
--   6. All time expressions assume UTC. Run ClickHouse with server timezone UTC,
--      or pass explicit timezones to toDate()/bucket expressions.
--   7. Rollups carry cluster/environment/gateway_name so multi-cluster and
--      multi-gateway deployments never merge unrelated traffic. If gateways are
--      shared by tenants, add a bounded tenant/route_namespace dimension here and
--      to the rollup MVs before production use.
--   8. Migration: CREATE TABLE IF NOT EXISTS does not alter an existing table.
--      This file targets a fresh v1.1 deployment. If an earlier table version
--      exists, create versioned tables (or an explicit migration) instead of
--      relying on this file to change an existing ORDER BY, type, or TTL.
--
-- For a single-node development cluster, replace ON CLUSTER '{cluster}' with
-- nothing, Replicated*MergeTree with MergeTree, and remove the storage_policy /
-- TO VOLUME parts. The table and query shapes stay the same.

CREATE DATABASE IF NOT EXISTS gateway_analytics ON CLUSTER '{cluster}';

-- ---------------------------------------------------------------------------
-- 1. Detail events
-- ---------------------------------------------------------------------------
-- Event time is the gateway's start_time (UTC). The table is sorted by
-- deployment + routing dimensions, then time, so queries that filter on
-- cluster/environment and service over a time window read a narrow range of
-- granules. event_time precedes route so a service + time query (without a
-- route filter) can still use the primary index. A route-only time query
-- (without service) cannot use route as a time prefix; include service for
-- efficient route-scoped detail, use the rollups for route trends, or add a
-- projection/versioned table if route-only detail access becomes required.
--
-- Multi-cluster note: queries should filter cluster and environment whenever
-- possible, because they are the leading primary-key columns.
--
-- event_id is part of the sorting key so ReplacingMergeTree can collapse
-- retried copies within a partition/shard during merges. It is NOT a global
-- exactly-once guarantee: duplicates replayed to a different shard cannot be
-- collapsed, and rollup MVs count every insert.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_events ON CLUSTER '{cluster}'
(
    event_id              UUID CODEC(ZSTD(1)),
    event_time            DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    ingest_time           DateTime64(3, 'UTC') DEFAULT now64(3) CODEC(DoubleDelta, ZSTD(1)),
    schema_version        UInt8,

    -- Kubernetes / gateway identity
    gateway_type          LowCardinality(String),   -- 'kgateway' | 'kong'
    cluster               LowCardinality(String),
    region                LowCardinality(String),
    environment           LowCardinality(String),
    namespace             LowCardinality(String),
    gateway_name          LowCardinality(String),
    pod_name              LowCardinality(String),
    pod_uid               String CODEC(ZSTD(1)),
    container             LowCardinality(String),

    -- Routing and HTTP semantics
    route                 LowCardinality(String),   -- route name, '' when unavailable
    service               LowCardinality(String),   -- stable backend service, '' when unavailable
    method                LowCardinality(String),
    authority             String CODEC(ZSTD(1)),     -- Host header; untrusted and high-cardinality
    path                  String CODEC(ZSTD(3)),     -- path only, query string stripped
    protocol              LowCardinality(String),
    status                UInt16 CODEC(T64, ZSTD(1)),
    bytes_sent            UInt64 CODEC(T64, ZSTD(1)),
    bytes_received        Nullable(UInt64) CODEC(T64, ZSTD(1)),
    duration_ms           Nullable(UInt32) CODEC(T64, ZSTD(1)),
    upstream_ms           Nullable(UInt32) CODEC(T64, ZSTD(1)),
    response_flags        LowCardinality(String),   -- '' when none / not reported
    response_code_details String CODEC(ZSTD(3)),    -- Envoy detail when available

    -- Correlation and client diagnostics
    request_id            String CODEC(ZSTD(1)),
    user_agent            String CODEC(ZSTD(3)),
    referer               String CODEC(ZSTD(3)),
    client_ip             Nullable(IPv6) CODEC(ZSTD(1)),
    client_ip_source      LowCardinality(String),   -- remote_addr | xff_first | unknown
    x_forwarded_for       String CODEC(ZSTD(3)),
    upstream_cluster      LowCardinality(String),   -- Envoy cluster / Kong upstream name
    upstream_host         String CODEC(ZSTD(1)),    -- actual peer, e.g. pod IP:port

    -- Secondary index. The primary key above already handles deployment +
    -- service + time lookups. The bloom filter only helps selective equality
    -- lookups when the key prefix is not available.
    INDEX idx_request_id request_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedReplacingMergeTree(
    '/clickhouse/tables/{shard}/gateway_analytics/http_events',
    '{replica}',
    ingest_time
)
-- event_time is DateTime64(3, 'UTC'), so date partition/TTL conversions use UTC.
PARTITION BY toDate(event_time)
ORDER BY (cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
TTL toDateTime(event_time) + INTERVAL 30 DAY TO VOLUME 'cold',
    toDateTime(event_time) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192, storage_policy = 'hot_cold';

-- ---------------------------------------------------------------------------
-- 2. Kafka source table and ingest materialized view
-- ---------------------------------------------------------------------------
-- Every ClickHouse node has this Kafka table. All nodes use the SAME group name,
-- so each Kafka partition is consumed by exactly one consumer across the
-- cluster. The row is written to that node's local replicated detail table and
-- replicated to the other replicas. Offsets are committed after the insert,
-- which makes this at-least-once (a crash can replay a batch).
--
-- The consumer group name must be different for independent ClickHouse
-- clusters (prod vs staging) that read the same topic. Prefer separate topics
-- per environment as well.
--
-- Poison-record and schema-drift policy: Vector validates fields and routes bad
-- records to the DLQ before Kafka. ClickHouse uses
-- kafka_handle_error_mode = 'stream': a record that fails ClickHouse parsing
-- becomes a row with _error/_raw_message and is captured by
-- http_events_ingest_errors instead of blocking the partition. The main MV
-- accepts only error-free rows with schema_version = 1; other versions go to
-- http_events_quarantine.
--
-- Kafka starts consuming as soon as the first MV is attached. The main MV is
-- created first so valid rows are not lost during setup. A record that fails
-- before the error/quarantine MVs are attached can be dropped, so create those
-- immediately (and stop the Kafka table while creating MVs on ClickHouse
-- versions that support SYSTEM STOP/START for Kafka tables). Test this on
-- staging before production.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_events_kafka ON CLUSTER '{cluster}'
(
    event_id              UUID,
    event_time            DateTime64(3, 'UTC'),
    schema_version        UInt8,

    gateway_type          LowCardinality(String),
    cluster               LowCardinality(String),
    region                LowCardinality(String),
    environment           LowCardinality(String),
    namespace             LowCardinality(String),
    gateway_name          LowCardinality(String),
    pod_name              LowCardinality(String),
    pod_uid               String,
    container             LowCardinality(String),

    route                 LowCardinality(String),
    service               LowCardinality(String),
    method                LowCardinality(String),
    authority             String,
    path                  String,
    protocol              LowCardinality(String),
    status                UInt16,
    bytes_sent            UInt64,
    bytes_received        Nullable(UInt64),
    duration_ms           Nullable(UInt32),
    upstream_ms           Nullable(UInt32),
    response_flags        LowCardinality(String),
    response_code_details String,

    request_id            String,
    user_agent            String,
    referer               String,
    client_ip             Nullable(IPv6),
    client_ip_source      LowCardinality(String),
    x_forwarded_for       String,
    upstream_cluster      LowCardinality(String),
    upstream_host         String
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka-0.kafka:9092,kafka-1.kafka:9092,kafka-2.kafka:9092',
    kafka_topic_list = 'gateway.http.events.v1',
    kafka_group_name = 'ch-gateway-http-v1',
    kafka_format = 'JSONEachRow',
    kafka_num_consumers = 2,
    kafka_max_block_size = 65536,
    kafka_handle_error_mode = 'stream',
    kafka_skip_broken_messages = 0,
    input_format_skip_unknown_fields = 1,
    date_time_input_format = 'best_effort';

-- Rows that failed ClickHouse parsing. This table can contain raw access-log
-- lines (potentially PII); keep its TTL short and restrict access.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_events_ingest_errors ON CLUSTER '{cluster}'
(
    ingest_time      DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    kafka_topic      String,
    kafka_partition  Int64,
    kafka_offset     Int64,
    raw_message      String CODEC(ZSTD(3)),
    error            String CODEC(ZSTD(3))
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/gateway_analytics/http_events_ingest_errors',
    '{replica}'
)
PARTITION BY toDate(ingest_time)
ORDER BY (ingest_time, kafka_topic, kafka_partition, kafka_offset)
TTL ingest_time + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192;

-- Rows with a different schema version. These are kept for diagnostics and
-- migration planning, not used by analytics.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_events_quarantine ON CLUSTER '{cluster}'
(
    ingest_time      DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    schema_version   UInt8,
    event_id         UUID CODEC(ZSTD(1)),
    event_time       DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    gateway_type     LowCardinality(String),
    cluster          LowCardinality(String),
    environment      LowCardinality(String),
    namespace        LowCardinality(String),
    gateway_name     LowCardinality(String),
    service          LowCardinality(String),
    route            LowCardinality(String),
    status           UInt16 CODEC(T64, ZSTD(1)),
    request_id       String CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree(
    '/clickhouse/tables/{shard}/gateway_analytics/http_events_quarantine',
    '{replica}'
)
PARTITION BY toDate(ingest_time)
ORDER BY (schema_version, gateway_type, cluster, environment, ingest_time)
TTL ingest_time + INTERVAL 30 DAY DELETE
SETTINGS index_granularity = 8192;

CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_analytics.http_events_mv ON CLUSTER '{cluster}'
TO gateway_analytics.http_events
AS
SELECT
    event_id,
    event_time,
    now64(3) AS ingest_time,
    schema_version,
    gateway_type,
    cluster,
    region,
    environment,
    namespace,
    gateway_name,
    pod_name,
    pod_uid,
    container,
    route,
    service,
    method,
    authority,
    path,
    protocol,
    status,
    bytes_sent,
    bytes_received,
    duration_ms,
    upstream_ms,
    response_flags,
    response_code_details,
    request_id,
    user_agent,
    referer,
    client_ip,
    client_ip_source,
    x_forwarded_for,
    upstream_cluster,
    upstream_host
FROM gateway_analytics.http_events_kafka
WHERE length(_error) = 0
  AND schema_version = 1;

-- Created after the main MV so valid data is not consumed-and-discarded during
-- a fresh setup. On ClickHouse versions with Kafka-table SYSTEM STOP/START, stop
-- consumption while creating all three MVs to avoid missing early error rows.
CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_analytics.http_events_ingest_errors_mv ON CLUSTER '{cluster}'
TO gateway_analytics.http_events_ingest_errors
AS
SELECT
    now64(3) AS ingest_time,
    _topic AS kafka_topic,
    _partition AS kafka_partition,
    _offset AS kafka_offset,
    _raw_message AS raw_message,
    _error AS error
FROM gateway_analytics.http_events_kafka
WHERE length(_error) > 0;

CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_analytics.http_events_quarantine_mv ON CLUSTER '{cluster}'
TO gateway_analytics.http_events_quarantine
AS
SELECT
    now64(3) AS ingest_time,
    schema_version,
    event_id,
    event_time,
    gateway_type,
    cluster,
    environment,
    namespace,
    gateway_name,
    service,
    route,
    status,
    request_id
FROM gateway_analytics.http_events_kafka
WHERE length(_error) = 0
  AND schema_version != 1;

-- ---------------------------------------------------------------------------
-- 3. 1-minute and 1-hour rollups
-- ---------------------------------------------------------------------------
-- These are pre-aggregated, not sampled: every event contributes. The narrow
-- dimensions are the ones used by dashboards and alerts. High-cardinality
-- fields (path, authority, user_agent, referer, request_id, client_ip) are
-- intentionally excluded from grouping; use the detail table for those.
--
-- Multi-cluster/multi-gateway note: cluster, environment, and gateway_name are
-- part of every rollup so unrelated deployments are never merged. The
-- *_requests coverage counters and max_* timestamps let coverage and freshness
-- queries run against rollups instead of scanning detail by time only.
--
-- The 1m table serves short windows and alerting; the 1h table serves the
-- long-term history. The query layer chooses the table by time range, which is
-- the same adaptive-resolution idea Cloudflare calls ABR, without dropping
-- any events.
--
-- Rollup quantile states can be large on high-cardinality dimension sets;
-- measure compressed rollup bytes/event and query latency before expanding
-- dimensions further.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_rollup_1m ON CLUSTER '{cluster}'
(
    bucket             DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    cluster            LowCardinality(String),
    environment        LowCardinality(String),
    gateway_type       LowCardinality(String),
    namespace          LowCardinality(String),
    gateway_name       LowCardinality(String),
    service            LowCardinality(String),
    route              LowCardinality(String),
    method             LowCardinality(String),
    status             UInt16,
    response_flags     LowCardinality(String),

    requests           SimpleAggregateFunction(sum, UInt64),
    bytes_sent         SimpleAggregateFunction(sum, UInt64),
    bytes_received     SimpleAggregateFunction(sum, UInt64),
    bytes_received_requests SimpleAggregateFunction(sum, UInt64),

    -- Additive coverage counters (rows where the optional field was present).
    route_present_requests      SimpleAggregateFunction(sum, UInt64),
    request_id_present_requests SimpleAggregateFunction(sum, UInt64),
    client_ip_present_requests  SimpleAggregateFunction(sum, UInt64),

    -- Freshness/processing-lag signals.
    max_event_time     SimpleAggregateFunction(max, DateTime64(3, 'UTC')),
    max_ingest_time    SimpleAggregateFunction(max, DateTime64(3, 'UTC')),

    latency_requests   SimpleAggregateFunction(sum, UInt64),
    latency_sum_ms     SimpleAggregateFunction(sum, UInt64),
    latency_quantiles  AggregateFunction(quantiles(0.5, 0.95, 0.99), UInt32),

    upstream_requests  SimpleAggregateFunction(sum, UInt64),
    upstream_sum_ms    SimpleAggregateFunction(sum, UInt64),
    upstream_quantiles AggregateFunction(quantiles(0.5, 0.95, 0.99), UInt32)
)
ENGINE = ReplicatedAggregatingMergeTree(
    '/clickhouse/tables/{shard}/gateway_analytics/http_rollup_1m',
    '{replica}'
)
PARTITION BY toDate(bucket)
ORDER BY (bucket, cluster, environment, gateway_type, namespace, gateway_name, service, route, method, status, response_flags)
TTL bucket + INTERVAL 45 DAY DELETE
SETTINGS index_granularity = 256;

CREATE TABLE IF NOT EXISTS gateway_analytics.http_rollup_1h ON CLUSTER '{cluster}'
(
    bucket             DateTime('UTC') CODEC(DoubleDelta, ZSTD(1)),
    cluster            LowCardinality(String),
    environment        LowCardinality(String),
    gateway_type       LowCardinality(String),
    namespace          LowCardinality(String),
    gateway_name       LowCardinality(String),
    service            LowCardinality(String),
    route              LowCardinality(String),
    method             LowCardinality(String),
    status             UInt16,
    response_flags     LowCardinality(String),

    requests           SimpleAggregateFunction(sum, UInt64),
    bytes_sent         SimpleAggregateFunction(sum, UInt64),
    bytes_received     SimpleAggregateFunction(sum, UInt64),
    bytes_received_requests SimpleAggregateFunction(sum, UInt64),

    route_present_requests      SimpleAggregateFunction(sum, UInt64),
    request_id_present_requests SimpleAggregateFunction(sum, UInt64),
    client_ip_present_requests  SimpleAggregateFunction(sum, UInt64),

    max_event_time     SimpleAggregateFunction(max, DateTime64(3, 'UTC')),
    max_ingest_time    SimpleAggregateFunction(max, DateTime64(3, 'UTC')),

    latency_requests   SimpleAggregateFunction(sum, UInt64),
    latency_sum_ms     SimpleAggregateFunction(sum, UInt64),
    latency_quantiles  AggregateFunction(quantiles(0.5, 0.95, 0.99), UInt32),

    upstream_requests  SimpleAggregateFunction(sum, UInt64),
    upstream_sum_ms    SimpleAggregateFunction(sum, UInt64),
    upstream_quantiles AggregateFunction(quantiles(0.5, 0.95, 0.99), UInt32)
)
ENGINE = ReplicatedAggregatingMergeTree(
    '/clickhouse/tables/{shard}/gateway_analytics/http_rollup_1h',
    '{replica}'
)
PARTITION BY toYYYYMM(bucket)
ORDER BY (bucket, cluster, environment, gateway_type, namespace, gateway_name, service, route, method, status, response_flags)
TTL bucket + INTERVAL 400 DAY DELETE
SETTINGS index_granularity = 512;

-- Rollups are fed by the detail table. MVs fire on inserts, not on background
-- merges. A duplicate event inserted twice is counted twice in the rollups even
-- if ReplacingMergeTree later removes the duplicate detail row. Dedup in
-- ReplacingMergeTree is per partition/shard at merge time; duplicates replayed
-- to another shard are not removed globally. This is an accepted at-least-once
-- trade-off for operational analytics; do not use these tables for billing or
-- legal counts.
--
-- MV failure policy: the rollup MVs are chained off http_events, so a rollup
-- insert failure can fail the detail insert depending on settings. Either
-- accept and monitor that coupling, or set materialized_views_ignore_errors
-- for rollup updates and rebuild rollups from detail when needed (verify the
-- setting behavior on your ClickHouse version). Backfill with bounded FINAL /
-- dedup when replay duplicates are possible.
CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_analytics.http_rollup_1m_mv ON CLUSTER '{cluster}'
TO gateway_analytics.http_rollup_1m
AS
SELECT
    toStartOfMinute(event_time) AS bucket,
    cluster,
    environment,
    gateway_type,
    namespace,
    gateway_name,
    service,
    route,
    method,
    status,
    response_flags,
    toUInt64(count()) AS requests,
    sum(bytes_sent) AS bytes_sent,
    sumIf(assumeNotNull(http_events.bytes_received), isNotNull(http_events.bytes_received)) AS bytes_received,
    countIf(isNotNull(http_events.bytes_received)) AS bytes_received_requests,
    countIf(route != '') AS route_present_requests,
    countIf(request_id != '') AS request_id_present_requests,
    countIf(isNotNull(client_ip)) AS client_ip_present_requests,
    max(event_time) AS max_event_time,
    max(ingest_time) AS max_ingest_time,
    countIf(isNotNull(duration_ms)) AS latency_requests,
    sumIf(assumeNotNull(duration_ms), isNotNull(duration_ms)) AS latency_sum_ms,
    quantilesStateIf(0.5, 0.95, 0.99)(assumeNotNull(duration_ms), isNotNull(duration_ms)) AS latency_quantiles,
    countIf(isNotNull(upstream_ms)) AS upstream_requests,
    sumIf(assumeNotNull(upstream_ms), isNotNull(upstream_ms)) AS upstream_sum_ms,
    quantilesStateIf(0.5, 0.95, 0.99)(assumeNotNull(upstream_ms), isNotNull(upstream_ms)) AS upstream_quantiles
FROM gateway_analytics.http_events
GROUP BY
    bucket, cluster, environment, gateway_type, namespace, gateway_name, service, route, method, status, response_flags;

CREATE MATERIALIZED VIEW IF NOT EXISTS gateway_analytics.http_rollup_1h_mv ON CLUSTER '{cluster}'
TO gateway_analytics.http_rollup_1h
AS
SELECT
    toStartOfHour(event_time) AS bucket,
    cluster,
    environment,
    gateway_type,
    namespace,
    gateway_name,
    service,
    route,
    method,
    status,
    response_flags,
    toUInt64(count()) AS requests,
    sum(bytes_sent) AS bytes_sent,
    sumIf(assumeNotNull(http_events.bytes_received), isNotNull(http_events.bytes_received)) AS bytes_received,
    countIf(isNotNull(http_events.bytes_received)) AS bytes_received_requests,
    countIf(route != '') AS route_present_requests,
    countIf(request_id != '') AS request_id_present_requests,
    countIf(isNotNull(client_ip)) AS client_ip_present_requests,
    max(event_time) AS max_event_time,
    max(ingest_time) AS max_ingest_time,
    countIf(isNotNull(duration_ms)) AS latency_requests,
    sumIf(assumeNotNull(duration_ms), isNotNull(duration_ms)) AS latency_sum_ms,
    quantilesStateIf(0.5, 0.95, 0.99)(assumeNotNull(duration_ms), isNotNull(duration_ms)) AS latency_quantiles,
    countIf(isNotNull(upstream_ms)) AS upstream_requests,
    sumIf(assumeNotNull(upstream_ms), isNotNull(upstream_ms)) AS upstream_sum_ms,
    quantilesStateIf(0.5, 0.95, 0.99)(assumeNotNull(upstream_ms), isNotNull(upstream_ms)) AS upstream_quantiles
FROM gateway_analytics.http_events
GROUP BY
    bucket, cluster, environment, gateway_type, namespace, gateway_name, service, route, method, status, response_flags;

-- ---------------------------------------------------------------------------
-- 4. Distributed read tables
-- ---------------------------------------------------------------------------
-- Application and Grafana queries use these tables. With one shard the
-- Distributed table simply picks one replica. With multiple shards it fans out;
-- aggregate with sum() and the *Merge() functions, never by selecting a state
-- column directly.
CREATE TABLE IF NOT EXISTS gateway_analytics.http_events_all ON CLUSTER '{cluster}'
AS gateway_analytics.http_events
ENGINE = Distributed('{cluster}', 'gateway_analytics', 'http_events', rand());

CREATE TABLE IF NOT EXISTS gateway_analytics.http_rollup_1m_all ON CLUSTER '{cluster}'
AS gateway_analytics.http_rollup_1m
ENGINE = Distributed('{cluster}', 'gateway_analytics', 'http_rollup_1m', rand());

CREATE TABLE IF NOT EXISTS gateway_analytics.http_rollup_1h_all ON CLUSTER '{cluster}'
AS gateway_analytics.http_rollup_1h
ENGINE = Distributed('{cluster}', 'gateway_analytics', 'http_rollup_1h', rand());
