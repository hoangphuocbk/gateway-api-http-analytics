# Response to `clickhouse-architecture-review.md`

> **Archive note:** This response is kept for tracking. It predates the current
> 3-node, 1-shard, 3-replica local-disk deployment and ClickHouse 26.11.20.21
> target. The current design is in [../../README.md](../../README.md).

We used the review in [clickhouse-architecture-review.md](clickhouse-architecture-review.md)
as the design check for the documentation split. The second static review pass
focused on key access paths, indexes, migration risk, and ingest guardrails.
This document records what we accepted, what we amended, what we fixed, and
what we left open. We left the original review file unchanged. Section 6
addresses the second-pass findings.

This review uses the current files in this repository, ClickHouse 25.8 (local
single-node adaptation, synthetic data), and Vector 0.63 as its basis. The
review environment had no live Kafka, ClickHouse cluster, Keeper, or S3 volume.
Integration behavior is still unverified.

## 1. Verdict

The review is directionally strong. Most findings are valid and led to better
design decisions:

- The design adds deployment identity dimensions to rollups.
- The design moves coverage/freshness off detail-only scans.
- The design treats Kong combined logs as degraded rather than attempting to
  reconstruct missing fields.
- The design distinguishes detail dedup from rollup idempotence.
- The design moves SLO paging toward gateway metrics.
- The design flags schema-version gating, poison-record handling, and client-IP
  trust.

The main problem with the review is its **implementation status claims**. At
review time, the v1.1 artifacts still needed validation. Validation showed that
two parts were actually broken:

1. The Vector config failed `vector validate` on Vector 0.63.
2. The ClickHouse rollup MVs failed to create because of an aggregate alias
   collision.

The review also missed one query bug and one internal inconsistency in its
recommended detail key. We fixed or recorded these items below.

## 2. Blocking findings found during this review

### 2.1 Vector 0.63 rejected the v1.1 config

The v1.1 validation/cap work introduced VRL type errors:

- `E651` unnecessary error coalescing on a known-string Kong field.
- `E110` fallible `length(.path)` because the path type was string-or-null.
- A fallible `slice` assignment in the length-cap block.
- Further unnecessary coalesces on Kong fields (`body_bytes_sent`, `xff`).

We fixed the caps and the Kong status code with typed locals, `truncate`,
and valid error handling. `vector validate --no-environment --skip-healthchecks
vector/agent.yaml` now passes with Vector 0.63. We also exercised sample
Kgateway, Kong, malformed, and missing-value records.

Vector partly implements the review's other hardening items: status-range
validation, negative-byte/duration checks, missing `gateway-name` failure,
field-length caps, and specific DLQ reasons. Section 5 lists the open items.

### 2.2 ClickHouse rollup MVs had an aggregate alias collision

Both rollup MVs used:

```sql
sumIf(assumeNotNull(bytes_received), isNotNull(bytes_received)) AS bytes_received
countIf(isNotNull(bytes_received)) AS bytes_received_requests
```

The target alias `bytes_received` shadowed the source column and produced:

```text
Aggregate function sumIf(assumeNotNull(bytes_received), ...) AS bytes_received
is found inside another aggregate function
```

The MVs now use the qualified name `http_events.bytes_received`. After the
fix, we executed the schema, the MVs, and the 12-query cookbook against
ClickHouse 25.8 with synthetic data.

The review's statement that v1.1 coverage/freshness was "implemented" was
therefore true at the SQL-text level. However, the coverage/freshness
implementation was not runnable until this fix.

### 2.3 Query 8 filtered impossible Kong fields

`sql/02_queries.sql` query 8 filtered `gateway_type = 'kong'` and
`service = 'orders'`. Kong combined logs have an empty service, so the query
returned no rows for the intended Kong source. The cookbook now uses Kgateway
with a populated service. It explicitly notes that Kong needs structured
enrichment or a separate client rollup for top-client analysis.

### 2.4 Referers still carried query strings

The privacy policy said no query strings, but the Vector parser only stripped
the path. The reference config now also strips the query and fragment from the
referer before Kafka/ClickHouse. Kong user-agent/referer unescaping remains
open.

## 3. Corrections to the review

### 3.1 The detail-key contradiction

Recommendation 1 says to add `gateway_name` to the detail sorting key. However,
the recommended key in the same section omits it:

```text
(cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
```

This key is also the current schema key. Putting `gateway_name` before
`event_time` would break service + time queries that do not know the logical
gateway. Putting it after `event_time` would not help filtering. We made this
decision:

- We keep `gateway_name` in the rollup dimensions and as a non-key detail
  filter.
- We keep the detail key as shown above.
- We revisit this decision only if measured detail query logs show
  gateway-scoped access is dominant.

The review's wording should have been "add deployment dimensions to
rollups. Consider gateway_name for the detail key pending workload
validation", not "add it to the detail key".

### 3.2 The route-vs-time critique is historical

The review correctly describes the pre-v1.1 key where route preceded
`event_time`. The current key moves `event_time` before route, so service + time
detail queries can use the primary index without a route filter. Query 7 is
consistent with that key. Query 8's real problem was the Kong/service mismatch
described above, not route ordering.

### 3.3 Other status corrections

The following review items were not implemented at review time. They remain
open:

- `parser_version` / `log_format` fields.
- Structured Kong parser profile.
- Environment injection for Vector cluster/region/environment.
- A trusted-proxy/client-IP algorithm beyond the marked XFF fallback.
- A structured client/IP rollup.
- Explicit tenant/route-namespace dimension.
- `pod_name` cardinality measurement/type change.
- DLQ `dlq_time` / parser-version metadata.
- S3 TTL/cold-read, replication, and live Kafka validation.

## 4. Dispositions by review recommendation

| # | Review topic | Disposition | Current state |
|---|---|---|---|
| 1 | Add cluster/environment/gateway_name dimensions | Accepted, with detail-key correction | Rollups now include all three. Detail includes cluster/environment but not gateway_name (intentional, see 3.1) |
| 2 | Redesign detail access and move coverage/freshness to rollups | Accepted | Coverage/freshness counters in both rollups. Query 10/11 use 1m rollup. Detail key moved time before route. Query 8 fixed |
| 3 | Harden the Vector -> Kafka -> ClickHouse contract | Accepted | Vector validation/caps fixed and passing. ClickHouse stream error mode, error table/MV, and schema-version quarantine added. CI contract test and staging setup-ordering test still open |
| 4 | Qualify dedup/MV behavior | Accepted | Docs/schema state per-shard/partition dedup and non-idempotent rollups. MV failure policy and replay tests open |
| 5 | Structured Kong logging as parity path | Accepted | Documented as degraded mode. Structured parser and `log_format`/`parser_version` still open |
| 6 | Partition/TTL/timezone details | Accepted | Documented daily/monthly partitions, UTC, cold TTL. Staging verification open |
| 7 | Check LowCardinality/type choices | Accepted | Documented measurement requirement. No blind type changes. Cardinality measurement open |
| 8 | Measure insert batching/part creation/format | Accepted | Documented measurement plan. Load tests open |
| 9 | Size rollup states and fix query routing | Accepted | Capacity arithmetic fixed. Quantile queries wrapped. Routing thresholds marked empirical. State measurement open |
| 10 | Privacy/security/operational hygiene | Partially implemented | Referer query/fragment stripping fixed. Env injection, trusted proxy, DLQ metadata/ACL, column TTL/hashing open |
| 11 | Gateway metrics as independent alerting path | Accepted | Documented metrics-vs-logs separation and reconciliation. Integration/dashboards open |

## 5. Validation evidence and remaining work

### Reproduced now

- `vector validate` passes with Vector 0.63 after the fixes above.
- VRL sample runs produced valid canonical events for Kgateway and Kong,
  referer query/fragment stripping, and DLQ reasons for malformed input.
- In the ClickHouse 25.8 local single-node adaptation, we ran schema/table/MV
  creation (including the error and quarantine tables/MVs) with synthetic data.
  We also ran all 12 cookbook queries with synthetic data. The adaptation
  removed `ON CLUSTER`. It replaced the Replicated* engines/TTL/cold-volume
  rules with local equivalents. It resolved `_all` reads to local tables. It
  created the Distributed table DDL with a dummy cluster configuration.

### Not yet verified

- Live Kafka topic/consumer-group behavior and offset/commit crashes.
- Replicated tables and shard fan-out through `Distributed`.
- S3 cold-volume TTL and cold-read latency.
- Live ClickHouse stream-error/quarantine capture, setup ordering, and MV
  failure policy.
- Migration of existing tables to the current key/types/MVs.
- Real cardinality, rollup state size, bytes/event, rows/insert, parts/hour.
- Structured Kong ingestion and end-to-end coverage.
- Production Vector Kubernetes source (RBAC, checkpoints, partial lines) and
  TLS.
- Load/stress tests at expected and peak traffic.

### Suggested order

1. **Before production ingestion:** check the implemented schema-version gate,
   stream-error capture, and quarantine path live, including MV setup ordering.
   Decide the migration policy for existing tables. Complete Vector env
   injection and trusted-proxy handling. Run a live Kafka/ClickHouse/S3
   integration test.
2. **Before Kong comparison:** implement structured Kong logging and the parser
   profile. Add `log_format`/`parser_version`. Check the coverage.
3. **Before scaling:** measure bytes/event, rollup state, rows/part, parts/hour.
   Tune Kafka/ClickHouse settings and query routing thresholds. Decide MV
   failure policy.
4. **After the core is stable:** tenant dimensions/row policies, client rollup,
   DLQ metadata/ACL hardening, UA/referer unescaping, and optional projection or
   detail-key changes based on query logs.

## 6. Second review pass

A second static pass focused on primary-key access paths, skip indexes, insert
mechanics, and ingest correctness. Its findings were mostly valid. The
resolutions are below.

### 6.1 Detail key: route vs time

The pass noted that `event_time` before `route` prevents a route-only time query
from using route as a key prefix. This is a real trade-off, not a bug:

- Service + time is the current detail access path (queries 7/8).
- Route-scoped detail queries should include the known service.
- The 1m/1h rollups serve route trends.
- Route-only detail access would need a projection or a versioned table, both of
  which add storage/write cost.

We keep the base key as
`(cluster, environment, gateway_type, namespace, service, event_time, route, event_id)`.
The data-model and ClickHouse docs document the limitation. The first review
preferred moving `event_time` before route to protect service + time. This pass
prefers route before time for route-only access. That is a genuine trade-off.
Only measured query logs can settle it.

### 6.2 Query and index fixes

- Query 6 now includes known `gateway_type`/`namespace`/`service` filters. As a
  result, `event_time` is the next primary-key column. The query includes a
  note that a global request-ID lookup needs a projection or lookup table.
- We removed the unused `idx_client_ip` bloom index. `idx_request_id` remains,
  but we must check it with `EXPLAIN indexes = 1` on representative data.
- Query 7 uses a null-safe p95 so all-NULL duration groups do not produce a
  misleading 0/NaN.
- Query 12 groups by cluster/environment/gateway_type/gateway_name and unions
  recent/baseline windows per deployment.

### 6.3 Ingest guardrails implemented

- The configuration enables `kafka_handle_error_mode = 'stream'`.
- The main ingest MV accepts only `length(_error) = 0` and
  `schema_version = 1`.
- The `http_events_ingest_errors` table and MV capture parse errors with raw
  message, error, topic/partition/offset.
- The `http_events_quarantine` table and MV capture non-v1 schema versions.
- The DDL creates the main MV before the capture MVs to protect valid data.
  Early error/quarantine records can be missed before those MVs exist. Staging
  must check setup ordering (use Kafka-table stop/start where supported) and the
  side tables' retention/ACLs.

### 6.4 Measurements and runtime validation still needed

- **LowCardinality risk** (`pod_name`, `gateway_name`, `route`, `service`,
  `upstream_cluster`): no production cardinality data is available. The docs now
  prescribe `uniq()` measurement and switching to `String` above the threshold.
  We made no blind type changes.
- **`bytes_sent`/`bytes_received` width:** We retain `UInt64`. Check the actual
  maxima before narrowing.
- **Insert batching/part rate:** The insert batching/part rate still requires
  load tests (`system.parts`, `system.kafka_consumers`, rows/insert,
  parts/hour). `kafka_max_block_size` remains an upper bound.
- **Kafka error/stream setup:** We checked static DDL creation locally, but we
  did not exercise the runtime stream-error/quarantine path against a live
  Kafka broker.
- **Vector -> ClickHouse contract test:** still open.

### 6.5 Migration risk

`CREATE TABLE IF NOT EXISTS` does not change an existing table. The current
DDL targets a fresh deployment. Existing tables need versioned tables or an
explicit migration for key/type/TTL/MV changes. The DDL header, the data-model
document, and the ClickHouse configuration guide now state this.

## Related documents

- [Original review](clickhouse-architecture-review.md)
- [Architecture overview](../01-architecture.md)
- [Data model](../02-data-model.md)
- [ClickHouse configuration](../03-clickhouse-configuration.md)
- [Vector configuration](../04-vector-configuration.md)
