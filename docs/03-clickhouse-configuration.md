# ClickHouse configuration

This document explains how to configure and operate the ClickHouse side of the
pipeline. The authoritative DDL is [sql/01_schema.sql](../sql/01_schema.sql); the
query cookbook is [sql/02_queries.sql](../sql/02_queries.sql). The data model
and query-routing rationale are in [02-data-model.md](02-data-model.md).

## 1. Prerequisites

### Cluster and macros

- A ClickHouse cluster (Keeper/ZooKeeper available) with the macros
  `{cluster}`, `{shard}`, and `{replica}` defined.
- The cluster used by `Distributed` tables is referenced as `{cluster}` and has
  `internal_replication = true`.
- For a single-node development environment, replace `ON CLUSTER '{cluster}'`
  with nothing, replace the `Replicated*MergeTree` engines with their local
  equivalents, and remove the `storage_policy`/`TO VOLUME` parts.
- Run ClickHouse with UTC as the server timezone, or make timezone handling
  explicit everywhere. Event timestamps and rollup buckets are UTC.

### Storage policy

The detail table uses a policy named `hot_cold`:

- volume `hot`: local NVMe/SSD;
- volume `cold`: S3 or another object store;
- rollups remain on local disks.

The shape of the server configuration is:

```xml
<storage_configuration>
  <disks>
    <hot>
      <path>/var/lib/clickhouse/hot/</path>
    </hot>
    <cold>
      <type>s3</type>
      <endpoint>https://s3.example.com/analytics/clickhouse/</endpoint>
      <!-- use secrets/credential provider, not committed credentials -->
    </cold>
  </disks>
  <policies>
    <hot_cold>
      <volumes>
        <hot><disk>hot</disk></hot>
        <cold><disk>cold</disk></cold>
      </volumes>
    </hot_cold>
  </policies>
</storage_configuration>
```

Verify the policy with:

```sql
SELECT policy_name, volume_name, disks
FROM system.storage_policies
WHERE policy_name = 'hot_cold';
```

The exact S3 disk parameters vary by ClickHouse version and provider; use your
platform's secret-management and endpoint conventions. Each replica stores its
own ClickHouse data, so cold storage cost scales with replication.

### Kafka connectivity

The reference DDL points at:

```text
kafka-0.kafka:9092,kafka-1.kafka:9092,kafka-2.kafka:9092
topic: gateway.http.events.v1
group: ch-gateway-http-v1
```

Replace these for each deployment. Prefer one topic and one ClickHouse consumer
group per environment (for example `gateway.http.events.prod.v1` and a matching
group) so production and staging cannot consume each other's events. Keep the
same group only across the ClickHouse nodes that should share consumption of one
topic. Use TLS/SASL settings appropriate to your cluster; secrets must not be
committed to this repository.

The topic must exist before ingestion starts. Auto-creation with broker defaults
is a common source of wrong partition/retention settings.

## 2. Objects in the DDL

| Object | Engine | Purpose |
|---|---|---|
| `http_events_kafka` | `Kafka` | Consumes the canonical JSON topic with stream error handling |
| `http_events_mv` | materialized view | Maps error-free v1 Kafka records to the detail table and sets `ingest_time` |
| `http_events_ingest_errors` + `http_events_ingest_errors_mv` | ReplicatedMergeTree + MV | Captures ClickHouse parse errors with raw message and Kafka position |
| `http_events_quarantine` + `http_events_quarantine_mv` | ReplicatedMergeTree + MV | Captures rows whose `schema_version` is not 1 |
| `http_events` | `ReplicatedReplacingMergeTree` | Per-request detail |
| `http_rollup_1m` | `ReplicatedAggregatingMergeTree` | 1-minute pre-aggregates |
| `http_rollup_1h` | `ReplicatedAggregatingMergeTree` | 1-hour pre-aggregates |
| `http_rollup_1m_mv`, `http_rollup_1h_mv` | materialized views | Aggregate detail inserts into rollups |
| `http_events_all`, `http_rollup_1m_all`, `http_rollup_1h_all` | `Distributed` | Read fan-out for applications/Grafana |

The MVs are insert-triggered. They do not backfill existing history and they do
not fire on background merges. A rollup backfill must be an explicit
`INSERT ... SELECT`; account for duplicate detail rows.

## 3. Kafka Engine settings

Current reference settings:

| Setting | Value | Notes |
|---|---|---|
| `kafka_broker_list` | example brokers | replace per deployment |
| `kafka_topic_list` | `gateway.http.events.v1` | use per-environment topics in production |
| `kafka_group_name` | `ch-gateway-http-v1` | shared by nodes that should share consumption; unique per independent cluster |
| `kafka_format` | `JSONEachRow` | simple contract; benchmark binary encoding only if needed |
| `kafka_num_consumers` | `2` | tune against partitions and node count |
| `kafka_max_block_size` | `65536` | an upper bound, not a guarantee of rows per part |
| `kafka_handle_error_mode` | `stream` | malformed records become error rows instead of blocking the partition |
| `kafka_skip_broken_messages` | `0` | retained; error mode handles malformed records |
| `input_format_skip_unknown_fields` | `1` | additive schema fields do not break parsing |
| `date_time_input_format` | `best_effort` | handles Vector's RFC3339 timestamps |

Every ClickHouse node has a Kafka table. All nodes in the same consumer group
share partitions, so a partition is consumed by one consumer across the group.
The consumed row is written to that node's local replicated tables and replicated
within its shard. This is why adding nodes helps ingestion only up to the number
of useful Kafka partitions.

### Poison-record and schema-version guardrails

The current DDL uses `kafka_handle_error_mode = "stream"`:

- records that fail ClickHouse parsing are captured by
  `http_events_ingest_errors` (raw message, error, topic/partition/offset);
- the main MV accepts only rows where `length(_error) = 0` and
  `schema_version = 1`;
- rows with a different schema version are captured by
  `http_events_quarantine` for diagnostics/migration planning.

Kafka starts consuming as soon as the first MV is attached. The main MV is
created first to avoid losing valid data; the error/quarantine MVs are created
immediately after. A record that fails before those MVs exist may be dropped.
On ClickHouse versions that support stopping/starting Kafka tables, create all
MVs while the Kafka table is stopped; otherwise start with an empty topic or
accept the small setup window. This ordering needs a staging test. The error
table contains raw access-log lines and needs short retention/restricted access.

## 4. Ingest and rollup MVs

`http_events_mv` maps the Kafka payload to the typed detail row and sets:

```sql
now64(3) AS ingest_time
```

The two rollup MVs group detail inserts by the bounded dimensions:

```text
(bucket, cluster, environment, gateway_type, namespace, gateway_name,
 service, route, method, status, response_flags)
```

and produce:

- counts and byte sums;
- coverage counters for optional fields;
- `max_event_time` / `max_ingest_time` for freshness and processing latency;
- latency and upstream latency sums and quantile states.

### Coverage and freshness

Coverage counters let dashboards show data quality without scanning detail by
time only:

- `bytes_received_requests`
- `route_present_requests`
- `request_id_present_requests`
- `client_ip_present_requests`
- latency/upstream request counts

For example, latency coverage is `sum(latency_requests) / sum(requests)` over the
selected window. Do not display a Kong p95 as "fast" while its coverage is zero.

Freshness uses both event time and ingest time:

- `max_event_time` is the latest event timestamp in the bucket.
- `max_ingest_time` is the latest ClickHouse ingest timestamp in the bucket.
- Their difference exposes processing lag; `now() - max(bucket)` gives a
  bucket-quantized staleness view.

### MV implementation notes

- The rollup target types use `SimpleAggregateFunction(sum/max, ...)` and
  `AggregateFunction(quantiles(...), UInt32)`. Query with `sum()` and
  `quantilesMerge()`, and index/wrap quantile results in a subquery where needed.
- Source-column references for `bytes_received` in the rollup MVs are
  table-qualified (`http_events.bytes_received`). This fixes the v1.1 alias
  collision where the aggregate alias shadowed the source column and made the
  DDL invalid.
- Do not edit a deployed rollup definition in place. Create a versioned
  table/MV, backfill it, and cut over.
- The MVs are chained: the Kafka ingest MV writes `http_events`, which triggers
  the rollup MVs. A rollup target failure can therefore fail the detail insert
  depending on settings. Decide and test the failure policy; do not assume
  rollups are independently retried.

## 5. Detail table layout

Current `ORDER BY`:

```text
(cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
```

Design notes:

- `event_time` precedes `route` so service + time detail queries can use the
  primary index without a route filter. A route-only time query (without
  service) cannot use route as a time prefix; include service, use rollups for
  route trends, or add a projection/versioned table if route-only detail access
  becomes a first-class requirement.
- `gateway_name` is intentionally not in the detail key. It is a rollup
  dimension and can be a non-key detail filter. Adding it before `event_time`
  would break the service + time prefix for queries that do not scope a logical
  gateway. See [02-data-model.md](02-data-model.md#detail-sort-key-and-partitions)
  for the trade-off.
- `event_id` is part of the key for best-effort `ReplacingMergeTree` dedup within
  a partition/shard.
- `ORDER BY` is immutable. Decide the key before production ingestion.
- The bloom index on `request_id` is a secondary aid for selective equality
  lookups; it does not make time-only scans cheap. It should be validated with
  `EXPLAIN indexes = 1`. The earlier `client_ip` bloom index was removed because
  no cookbook query uses client-IP equality (query 8 groups by IP).

Partitions and TTL:

```sql
PARTITION BY toDate(event_time)
ORDER BY (cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
TTL toDateTime(event_time) + INTERVAL 30 DAY TO VOLUME 'cold',
    toDateTime(event_time) + INTERVAL 90 DAY DELETE
```

This gives approximately 90 daily detail partitions under the default retention.
The 1h rollup uses monthly partitions and a 400-day TTL. Monitor active part
counts per partition in staging and production.

The current default detail retention is 30 days hot + 60 days cold. If the
business requires a year of raw detail, change the TTL deliberately and measure
cost; if it requires immutable raw logs, use an object-storage archive instead
of extending ClickHouse retention indefinitely.

## 6. Compression, types, and indexes

### Types and codecs

| Field class | Choice |
|---|---|
| Timestamps | `DateTime64(3, 'UTC')`, `DoubleDelta` + ZSTD |
| Low-cardinality dimensions | `LowCardinality(String)` (gateway type, namespace, service, route, method, protocol, response flags, cluster/region/environment) |
| High-cardinality/untrusted strings | plain `String` + ZSTD (authority, path, user agent, referer, request ID, response detail, XFF) |
| Integer measures | `T64` + ZSTD for status, byte counts, durations |
| Client address | `IPv6` (accepts IPv4) |
| Missing measurements | `Nullable` only for `bytes_received`, `duration_ms`, `upstream_ms`, `client_ip` |
| Event IDs | `UUID` with ZSTD |

Do not put `LowCardinality` on attacker-controlled or high-cardinality fields.
Measure distinct counts before retaining `LowCardinality` on `pod_name` and
label/gateway-derived values: `pod_name` over 90 days can exceed 10K unique
values in large clusters. If so, switch it to `String`.

Codecs are starting points. Verify compressed bytes per column with
`system.columns`/`system.parts` on representative data before changing them.
Do not guess at LowCardinality safety: measure cardinalities on a staging sample
(for example `uniq(pod_name)`, `uniq(gateway_name)`, `uniq(route)`, `uniq(service)`
over a representative window) and switch a field to `String` if it exceeds the
LowCardinality guideline. `bytes_sent`/`bytes_received` are intentionally
`UInt64`; verify the actual maxima before considering narrower integers.

### Indexes

- Detail index granularity: 8192.
- Rollup index granularity: 256 (1m) / 512 (1h).
- Bloom filter: `request_id` only, granularity 4. Validate with `EXPLAIN indexes = 1`; re-add a `client_ip` index only with a selective equality query.
- Add n-gram or other skip indexes only after measuring pruning and write cost.

Use `EXPLAIN indexes = 1` to confirm a query's key/index plan. Do not add indexes
that do not change the chosen granules.

## 7. Performance and capacity

### Insert batching and parts

The Kafka Engine is the only intended direct inserter. Do not add a second
high-frequency inserter for the same rows. `kafka_max_block_size` is an upper
bound; actual rows per insert and parts created per hour must be measured.
Monitor:

- rows/insert and parts created/hour per table/partition;
- active part counts and merge activity;
- Kafka consumer lag and errors;
- total Kafka consumers versus useful partition parallelism.

`kafka_num_consumers` is per node. Total consumers = consumers/node × nodes;
do not exceed useful parallelism. More consumers than partitions leaves idle
threads and increases JSON-parsing overhead.

### Capacity math

Use measured compressed bytes per event:

```text
detail_storage ≈ R × 86,400 × B × RF × retention_days
```

where `R` is requests/second, `B` is compressed bytes/event in ClickHouse, and
`RF` is replication factor. Add 20-30% for indexes, merge headroom, and
temporary parts. Kafka storage needs its own calculation with Kafka retention,
replication, and compressed message size. Rollups are a separate term: measure
compressed rollup bytes per row, dimension cardinality, and quantile state size;
they can be material.

For example, 1,000 events/s at 200 compressed bytes/event and RF=3 is about
17.3 GB/day per replica, about 51.8 GB/day total, and about 1.55 TB for 30 days
of hot detail before overhead. At 10,000 events/s the same assumptions are
about 15.5 TB total for 30 days. Increase retention only after measuring `B`
and rollup state size.

### Query routing

- 1m rollup for short/recent windows (start with <=24-72 hours; tune from
  measured scan cost).
- 1h rollup for longer windows, up to 400 days.
- Explicit non-overlapping bounds when a range spans the 45-day 1m retention.
  Never sum both tables over the same buckets.
- Detail for request/path/client investigations with bounded time and selective
  dimensions.
- Use rollups for coverage and freshness; do not scan detail by time only.

Avoid:

- time-only detail scans;
- scheduled `OPTIMIZE TABLE ... FINAL`;
- unbounded detail queries from self-service tools;
- comparing null latency as if it were zero;
- rolling up high-cardinality fields into the core rollups without measuring
  state growth.

### Scaling

- Kafka partitions cap Kafka Engine parallelism; add partitions before consumers.
- Add ClickHouse replicas for read availability and shards for write/CPU/local
  disk capacity.
- With multiple shards, create the Kafka table on each node with one shared
  consumer group, query through the `*_all` Distributed tables, and aggregate
  with `sum()`/`*Merge()`.
- Use unique consumer-group names for independent clusters reading the same
  topic.
- Keep Keeper healthy; it participates in replication metadata.

## 8. Validation and operations

### Current validation state

The current v1.1 artifacts (after the fixes documented in
[05-review-response.md](05-review-response.md)) were checked against ClickHouse
25.8 using a single-node adaptation and synthetic data:

- schema/table creation, MVs, and all 12 cookbook queries ran;
- the single-node adaptation replaced replicated engines with local MergeTree
  engines, omitted the cold-volume TTL, resolved `_all` reads to local tables,
  and created Distributed DDL with a dummy cluster definition;
- the earlier rollup MV alias error (`bytes_received`) was fixed;
- the query 8 source/filter mismatch was corrected;
- Kafka Engine table creation, error/quarantine MV shapes, and the MV query shapes were exercised locally.
- The second pass fixed query 6 prefix filters, made query 7 p95 NULL-safe, grouped query 12 by deployment, and removed the unused `client_ip` bloom index.

Still required in staging:

- live Kafka consumption and offset behavior;
- replication and shard fan-out;
- S3 cold-volume TTL moves;
- live error-mode/quarantine capture, setup ordering, and MV failure policy;
- migration of existing tables to the current key/types/MVs;
- `EXPLAIN indexes = 1` for queries 4/5/6/7/10/11 on a multi-shard cluster;
- low-cardinality/unique counts and bytes/event measurements;
- load tests at expected/peak traffic.

### Useful checks

```sql
-- Partition/part growth
SELECT partition, count() AS parts, sum(rows) AS rows,
       formatReadableSize(sum(bytes_on_disk)) AS size
FROM system.parts
WHERE active AND database = 'gateway_analytics' AND table = 'http_events'
GROUP BY partition
ORDER BY partition;

-- Query plan (run for representative rollup and detail queries)
EXPLAIN indexes = 1
SELECT ...
FROM gateway_analytics.http_rollup_1m
WHERE bucket >= now() - INTERVAL 15 MINUTE
  AND cluster = 'prod-us'
  AND environment = 'prod';
```

Also monitor Kafka-group lag, `system.kafka_consumers` errors (fields vary by
version), insert/merge metrics, and cold-read latency.

### Schema evolution and recovery

- Add columns additively with defaults; avoid renames. Add a new schema version
  when semantics change.
- `CREATE TABLE IF NOT EXISTS` does not alter an existing table. This file targets
  a fresh deployment; for existing tables, create a versioned table (or run an
  explicit migration) rather than rerunning the DDL and assuming the new key,
  types, or MVs were applied.
- Changing a rollup definition requires a versioned table/MV and an explicit
  backfill.
- Replay/backfill into a dedicated consumer group/table, then cut over; do not
  reset live offsets casually.
- Backfill from deduplicated detail when duplicates are plausible. Remember that
  rollups are non-idempotent and can overcount replays.

## 9. Security

- Keep dashboards on read-only users; restrict write access to the ingestion
  path and operational tooling.
- Use TLS and authentication for ClickHouse, Kafka, and S3. Keep credentials in
  secrets, never in DDL or docs.
- If namespaces map to teams/tenants, add bounded tenant/route-namespace
  dimensions and row policies before onboarding shared gateways.
- Grant only the permissions needed for `ON CLUSTER` DDL and ingestion.
- Limit who can query detail containing IP addresses, user agents, and referers;
  apply retention/TTL and, if needed, hashing or column-level TTL.

## 10. Known gaps and next steps

1. Validate stream error capture and the quarantine path live, including MV
   setup ordering and error-table retention/ACL.
2. Decide the migration policy for any existing v1 tables (versioned tables or
   explicit migration).
3. Add `log_format`/`parser_version` once the structured Kong profile exists.
4. Decide the route-only detail access path (service-scoped queries,
   projection, or versioned table) after measuring query logs.
5. Decide whether explicit tenant/route-namespace dimensions are required.
6. Measure LowCardinality cardinalities, bytes widths, rollup state size, insert
   sizes/part creation, and query routing thresholds.
7. Add an optional client/IP rollup if continuous top-talker monitoring is a
   product requirement.
8. Validate S3 TTL, replication, and crash/replay behavior on staging.

## Related documents

- [Architecture overview](01-architecture.md)
- [Data model](02-data-model.md)
- [Vector configuration](04-vector-configuration.md)
- [Review response](05-review-response.md)
- [ClickHouse schema](../sql/01_schema.sql)
- [Query cookbook](../sql/02_queries.sql)
