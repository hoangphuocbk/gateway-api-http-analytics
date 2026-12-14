# ClickHouse Architecture Review — Gateway API HTTP Analytics

**Scope:** Kgateway (Envoy) and Kong Gateway API traffic on Kubernetes  
**Pipeline:** Vector Agent (DaemonSet) -> Kafka -> ClickHouse Kafka Engine -> Materialized Views -> detail + rollup tables  
**Artifacts reviewed:** `README.md`, `sql/01_schema.sql`, `sql/02_queries.sql`, `vector/agent.yaml`  
**Review basis:** static review using the ClickHouse architecture-advisor and best-practices rules. No live ClickHouse/Vector cluster was available; validation SQL below must still be run in staging.

---

## Workload Summary

- **Workload:** Observability — HTTP access-log analytics across multiple Kubernetes gateway deployments.
- **Latency target:** Not explicitly stated. Implied near-real-time dashboards/alerts on 1-minute buckets and interactive detail lookups on short windows. Confirm an explicit freshness SLO (for example p95 dashboard freshness < 60–90s).
- **Data shape:** Append-only request events, full fidelity (no sampling), assumed ~200 compressed bytes/event in examples, expected throughput still an open question (capacity examples cover 1k–10k req/s). Retention: detail 30d hot + 60d cold, 1m rollups 45d, 1h rollups 400d.
- **Primary query patterns:**
  - Error rate / 5xx spikes by gateway, namespace, service, route, status, `response_flags`.
  - Latency and upstream-latency quantiles by route/service.
  - Request lookup by `request_id`.
  - Failing paths and top client IPs on bounded windows.
  - Traffic/bandwidth trends, coverage, freshness, and day-over-day drops.
- **Operational constraints:** Vector DaemonSet reading pod logs; shared Kafka; ClickHouse cluster with Keeper and S3 `hot_cold` storage policy; at-least-once delivery; no exact billing/audit guarantees; no request/response bodies, cookies, auth headers, or query strings. Kong combined logs lack timings, routes, services, request IDs, and upstream error detail unless enriched.

---

## Rules Checked

### Violations / Partial Compliance (before v1.1 changes)

- **`schema-pk-plan-before-creation` — Violation (design-time):** `ORDER BY` is immutable, yet the detail key and both rollup keys omitted `cluster`, `environment`, and `gateway_name`, even though the canonical contract and rollout plan include multiple clusters, environments, and logical gateways.
- **`schema-pk-prioritize-filters` — Violation:** Rollups could not be filtered or grouped by `cluster`, `environment`, or `gateway_name`. Detail queries filtering by these columns could not use the primary index as a prefix.
- **`schema-pk-filter-on-orderby` — Violation:**
  - Coverage query 10 filtered only on `event_time` on the detail table, skipping the entire `(gateway_type, namespace, service, route)` prefix.
  - Query 8 filtered `gateway_type`, `namespace`, `service`, then `event_time`, but `route` sat between `service` and `event_time`, so the time range was not a contiguous primary-key prefix.
  - Query 7 filtered `service + time` without `route` and read all routes for that service in the day partitions.
- **`schema-types-lowcardinality` — Risk of violation:** `pod_name` is `LowCardinality(String)` in the 90-day detail table. In large clusters with rolling pods, distinct pod names over 90 days can exceed the <10K guideline. Label-derived `gateway_name` and gateway-derived `route`/`service` also need cardinality validation.
- **`insert-batch-size` — Needs validation:** `kafka_max_block_size = 65536` is configured, but actual rows per part and part-creation rate are not guaranteed at low traffic or across many consumer threads/nodes.

### Compliant / Sound Choices

- **`schema-types-native-types` — Compliant:** Native `UUID`, `DateTime64(3)`, `IPv6`, numeric types, and bounded `LowCardinality` dimensions are used instead of stringly-typed fields.
- **`schema-types-minimize-bitwidth` — Compliant:** `status UInt16`, durations `UInt32`, `schema_version UInt8`; confirm whether `bytes_sent UInt64` is needed or justified by traffic characteristics.
- **`schema-types-avoid-nullable` — Compliant:** `Nullable` is limited to genuinely missing measurements/metadata (`bytes_received`, `duration_ms`, `upstream_ms`, `client_ip`). Keeping NULL rather than 0 is correct for averages and quantiles.
- **`schema-pk-cardinality-order` — Mostly compliant:** Detail key progresses broadly from lower-cardinality dimensions to `event_time` and `event_id`; missing cluster/gateway dimensions and time-vs-route placement were the issues.
- **`schema-partition-low-cardinality` — Compliant with monitoring:** ~90 daily detail partitions and ~45 daily 1m partitions are bounded; 400 days monthly for 1h rollup is ~14 partitions. Monitor with `system.parts`.
- **`schema-partition-lifecycle` — Compliant:** Daily/monthly partition keys align with TTL delete and hot-to-cold moves; no row-by-row deletion pattern.
- **`schema-partition-query-tradeoffs` — Documented, but detail claims need tightening:** Partition pruning by day works for time filters, but dimension-first sorting means time-only detail queries still scan the selected day partition.
- **`schema-json-when-to-use` — Compliant:** Fixed typed columns avoid dynamic JSON and mapping explosion.
- **`query-mv-incremental` — Compliant:** Incremental MVs with `-StateIf`/`*Merge` states, `AggregatingMergeTree` targets, and query-side `sum()` / `quantilesMerge()` match the documented pattern. Backfill limitation is acknowledged.
- **`query-mv-refreshable` — Not applicable:** No complex joins or scheduled batch transformations in the MV path.
- **`query-index-skipping-indices` — Compliant with caveats:** Bloom filters on `request_id` and `client_ip` are appropriate for selective equality lookups outside `ORDER BY`, but must be validated with `EXPLAIN indexes = 1` and real selectivity; they do not replace time scoping.
- **`insert-mutation-avoid-update` / `insert-mutation-avoid-delete` — Compliant:** Append-only ingestion; `ReplacingMergeTree` has the `ingest_time` version column; TTL handles lifecycle.
- **`insert-optimize-avoid-final` — Compliant:** Bounded `FINAL` in queries is recommended, not scheduled `OPTIMIZE TABLE FINAL`. That prohibition should remain explicit.
- **`query-join-*` / `decision-join-enrichment` — Not currently applicable:** No runtime joins; Kubernetes and gateway metadata are denormalized in Vector. If route/tenant metadata lookups are added later, prefer dictionaries or denormalization over repeated runtime joins.

---

## Key Decisions

1. **Keep Kafka Engine + materialized view ingestion** — appropriate for multiple gateway producers, burst buffering, and replay. Per `decision-ingestion-strategy`, this is `derived` guidance for bursty/multi-writer/decoupled ingestion; verify it remains right with real throughput and part-rate measurements.
2. **Keep fixed typed schema rather than dynamic JSON** — aligns with `schema-json-when-to-use` and the compression goal.
3. **Keep incremental rollups plus detail fallback** — aligns with `query-mv-incremental` and the advisor's dual-path idea for hot dashboards (`derived`). Do not add refreshable MVs unless a future join/enrichment use case requires them.
4. **Add missing identity dimensions before production tables** — `cluster`, `environment`, `gateway_name` (and explicit `tenant` if gateways are shared) must be designed into rollups and sort keys now because `ORDER BY` is immutable (`schema-pk-plan-before-creation`).
5. **Move coverage and freshness off detail scans** — keep detail for investigations; add additive coverage counters and max timestamps to rollups (`derived` from `schema-pk-filter-on-orderby` and `query-mv-incremental`).
6. **Treat Kong combined logs as degraded mode** — target a structured Kong logging profile for parity; do not build latency/upstream-failure comparisons on combined logs.

---

## Recommendations

### 1. Add cluster, environment, gateway, and tenant dimensions to rollups and detail keys

**Status:** Implemented in v1.1 schema/queries for `cluster`, `environment`, and `gateway_name`; tenant/route_namespace remains a design-time follow-up if gateways are shared.

**What**
Add bounded identity dimensions to both rollup tables and their MVs, and add `cluster`/`environment`/`gateway_name` to the detail sorting key before production creation. Include an explicit bounded `tenant` or `route_namespace` dimension if gateways are shared by teams.

**Why**
Rollups previously aggregated across all `cluster`, `environment`, `region`, and `gateway_name` values. Once multiple clusters share the tables, counts from different clusters merge and cannot be separated. Per `schema-pk-prioritize-filters`, frequently filtered columns such as cluster/environment must be in the key; per `schema-pk-plan-before-creation`, this is expensive to fix later.

**How**
Both rollup tables/MVs now include `cluster`, `environment`, `gateway_name` in columns, `GROUP BY`, and `ORDER BY`. Detail now uses:

```text
(cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
```

If most queries filter a specific cluster first, consider cluster-leading rollup ordering or a projection, verified with `EXPLAIN`. Because rollup definitions are part of the table contract, create new versioned tables/MVs and backfill rather than editing a deployed definition in place.

**Category:** derived (based on official primary-key rules and multi-cluster workload)  
**Confidence:** high  
**Source:**
- Per `schema-pk-plan-before-creation`, `schema-pk-prioritize-filters`, `schema-pk-filter-on-orderby`
- https://clickhouse.com/docs/best-practices/choosing-a-primary-key
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key

**Validation**
- `EXPLAIN indexes = 1 SELECT ... FROM gateway_analytics.http_rollup_1m_all WHERE bucket >= now() - INTERVAL 15 MINUTE AND cluster = 'prod-us' AND environment = 'prod'`
- Compare one route's rollup totals filtered by cluster/gateway against detail totals for the same window.
- Run `SELECT cluster, environment, gateway_name, uniq(namespace), uniq(service), uniq(route) FROM ... GROUP BY ...` on staging data to confirm the added dimensions remain bounded.

---

### 2. Redesign detail access paths and move coverage/freshness metrics to rollups

**Status:** Implemented in v1.1 schema/queries; optional projection vs key reorder still needs measured query-log validation.

**What**
Do not use the detail table for time-only coverage queries. Add additive coverage/freshness fields to rollups and revisit the detail `ORDER BY` or add projections for time-only and request lookup patterns.

**Why**
Per `schema-pk-filter-on-orderby`, querying `http_events_all` with only `event_time >= ...` skips all leading key columns and scans the day partition. Query 7 (`service + time`, no route) and query 8 (`gateway_type + namespace + service + time`, route unfiltered) also could not use `event_time` as a contiguous key prefix because `route` preceded it. Bloom indexes help `request_id`/`client_ip` equality under `query-index-skipping-indices`, but only after time scoping.

**How**
Rollups now carry:

```sql
bytes_received_requests      SimpleAggregateFunction(sum, UInt64)
route_present_requests       SimpleAggregateFunction(sum, UInt64)
request_id_present_requests  SimpleAggregateFunction(sum, UInt64)
client_ip_present_requests   SimpleAggregateFunction(sum, UInt64)
max_event_time               SimpleAggregateFunction(max, DateTime64(3, 'UTC'))
max_ingest_time              SimpleAggregateFunction(max, DateTime64(3, 'UTC'))
```

Coverage query 10 and freshness query 11 now run on the 1m rollup. Freshness includes staleness and event-to-ingest lag rather than only `now() - max(bucket)`, which is quantized to bucket boundaries.

For detail:
- The key now places `event_time` before `route` inside a service, so service + time queries use the primary index.
- Still avoid time-only detail scans; if unconstrained detail scans become common, add a time-first projection (increases storage/write cost) or revisit the key based on measured query logs.
- Always apply explicit time bounds and bounded dimensions on detail.

**Category:** derived  
**Confidence:** high for moving coverage to rollups; medium for projection vs key reorder until query logs are measured  
**Source:**
- Per `schema-pk-filter-on-orderby`, `schema-pk-prioritize-filters`, `query-mv-incremental`, `query-index-skipping-indices`
- https://clickhouse.com/docs/best-practices/use-data-skipping-indices-where-appropriate
- https://clickhouse.com/docs/best-practices/use-materialized-views

**Validation**
- `EXPLAIN indexes = 1` for queries 6–10; record `read_rows`, `read_bytes`, and index pruning from `system.query_log`.
- Rewrite query 10 against rollups and confirm identical percentages versus a bounded detail sample for one hour.
- Test `client_ip` bloom filter with NULLs and IPv4-mapped IPv6 values.

---

### 3. Harden the Vector → Kafka → ClickHouse contract against poison records and silent schema drift

**Status:** Partially implemented in v1.1: Vector validates timestamps/status/byte/duration ranges and caps field lengths, sending failures to DLQ. Still open: `schema_version` gating in ClickHouse, `kafka_handle_error_mode`/error-table activation, CI Vector-JSON -> ClickHouse contract test, and optional `parser_version`/`log_format` fields.

**What**
Validate and range-check every field in Vector before Kafka, enforce `schema_version`, cap string lengths, and configure ClickHouse to isolate parsing errors instead of stalling a partition.

**Why**
`kafka_skip_broken_messages = 0` means one value rejected by ClickHouse blocks that consumer partition. Vector originally converted inputs with `to_int(...) ?? 0`, allowing negative values, values exceeding `UInt32`/`UInt16`, missing response codes becoming `status = 0`, and unbounded strings. `schema_version` is carried but not enforced. This is a correctness and availability risk.

**How**
- Vector (implemented): reject missing/invalid `response_code` (`100..599`), negative byte counts, negative/out-of-range durations, missing `gateway-name`; send to DLQ with specific reasons; cap unbounded string fields; comments on trusted proxy, `read_from`, and per-environment config.
- Vector (open): unescape escaped characters in Kong combined regex or move to structured JSON; add `parser_version`/`log_format`.
- ClickHouse (open): verify and enable `kafka_handle_error_mode = 'stream'` with an error MV/table capturing `_error`/raw data (verify 25.8 behavior), or otherwise prove malformed records do not hang a partition. Add `schema_version` gate/quarantine MV.
- CI (open): contract test inserting representative Vector JSON into the ClickHouse Kafka-table schema covering timestamp precision versus `DateTime64(3)`, UUID serialization, nullable fields, int ranges, and invalid UTF-8.

**Category:** derived for contract validation and schema gating; field for specific length limits and parser heuristics  
**Confidence:** high for range/contract validation; medium for chosen limits and error-handling setting details  
**Source:**
- https://clickhouse.com/docs/engines/table-engines/integrations/kafka
- https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/
- https://clickhouse.com/docs/best-practices/selecting-an-insert-strategy
- Field note: specific per-field length caps are heuristic and depend on traffic/attack profile; validate against real log samples.

**Validation**
- Inject malformed JSON, negative durations, oversized strings, missing status, and unknown `schema_version` into staging; verify DLQ/error table entries with no consumer lag growth.
- Verify `system.kafka_consumers` shows no exceptions and `system.parts` does not create tiny parts from retries.

---

### 4. Qualify deduplication and materialized-view behavior

**Status:** Documented in v1.1 schema/README; failure-policy decision and staging test remain open.

**What**
Document the actual dedup boundary of `ReplacingMergeTree` and the failure/duplication semantics of chained MVs; decide and test MV error behavior.

**Why**
`ReplacingMergeTree` deduplicates rows with the same sorting key at merge time within a partition/shard. Duplicates replayed across a consumer rebalance or into another shard cannot be collapsed. Rollups built by insert-triggered MVs double-count duplicates. In addition, the Kafka ingest MV inserts into `http_events`, which triggers the two rollup MVs; a failure in a rollup target insert can fail the detail insert depending on settings. Per `decision-late-arriving-upserts`, ReplacingMergeTree with a version column is official for replacement semantics; global exactly-once claims are not.

**How**
- Keep `ReplacingMergeTree(ingest_time)`; retain bounded `FINAL` usage and never schedule `OPTIMIZE TABLE FINAL` (`insert-optimize-avoid-final`).
- README/schema now state dedup is best-effort within shard/partition only; rollups are at-least-once and non-idempotent.
- Decide rollup error policy: accept coupled failure and monitor it, or set `materialized_views_ignore_errors` for rollup MVs (verify behavior on 25.8) with alerting/backfill procedures.
- Backfill rollups from detail with deduplication or bounded `FINAL` where replay duplicates are plausible.
- For stronger dedup, consider deterministic `event_id` plus shard-stable routing or a dedup stage before aggregation.

**Category:** official for ReplacingMergeTree semantics and version-column usage; derived for shard-level limits and MV cascade behavior  
**Confidence:** high for dedup scope; medium for exact failure propagation until tested on the deployed ClickHouse version  
**Source:**
- Per `insert-mutation-avoid-update`, `insert-optimize-avoid-final`
- https://clickhouse.com/docs/en/guides/replacing-merge-tree
- https://clickhouse.com/docs/materialized-view/incremental-materialized-view
- `decision-late-arriving-upserts`

**Validation**
- Simulate a consumer replay and crash between insert and offset commit; query bounded `FINAL` detail versus per-shard totals and compare rollup counts.
- Test rollup target failure in staging (for example revoke rollup insert permission) to observe whether detail ingestion fails.
- Confirm no scheduled `OPTIMIZE TABLE ... FINAL` exists in operations runbooks.

---

### 5. Use structured Kong logging as the parity path, not combined-log regex as the target

**Status:** Documented in v1.1 README; structured parser profile remains open.

**What**
Add a structured Kong logging profile (for example Kong `file-log`/`http-log` JSON or OpenTelemetry logging) and treat the combined-log parser as a degraded fallback. Add `log_format`/`parser_version` to the schema when implemented.

**Why**
Kong combined logs lack timing, upstream latency, route/service identity, request ID, request length, upstream status, and `authority`. No ClickHouse design can reconstruct those fields. Structured logs provide `latencies`, route/service, upstream status, and client metadata with far less brittle parsing. The current combined regex also does not unescape `\"`/`\\` in user agents and referers.

**How**
- Define a second parser profile in Vector for Kong structured JSON; map fields into the same canonical schema; preserve nullable semantics for missing fields.
- Prefer file/http/OTel log emission over scraping non-structured combined output; strip headers/query strings and extract only allowlisted fields.
- Keep the combined parser for migration, tagged with `log_format = 'kong_combined'` versus `'kong_json'`.
- Document byte semantics differences (`body_bytes_sent` vs Envoy `bytes_sent`) and do not mix them in one metric without labeling.
- For XFF/client IP, define trusted proxy/hop-count handling; do not treat `xff_first` as trustworthy by default. Behind an L4 load balancer, both Envoy downstream address and Kong `remote_addr` may be the load balancer.

**Category:** field (heuristic/experience-based recommendation for using structured logs and vendor-specific plugins; partially supported by official logging docs)  
**Confidence:** medium  
**Source:**
- https://www.envoyproxy.io/docs/envoy/latest/configuration/observability/access_log/usage
- https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/
- Kong structured logging plugin documentation (verify plugin availability in your Kong edition/version)

**Validation**
- Compare Kong JSON fields against combined fields on the same requests for one hour; verify durations, upstream status, route, and service coverage percentages.
- Test escaped quotes, IPv6, multi-value XFF, missing UA/referer, and malformed request lines in parser unit tests; confirm DLQ counts.
- Check coverage query reports expected non-null percentages per gateway and log format.

---

### 6. Fix partitioning, TTL, timezone, and partition-count details explicitly

**Status:** Documented in v1.1 README/schema; staging verification of UTC/TTL/cold volume remains open.

**What**
Keep daily detail/1m partitions and monthly 1h partitions, but make timezone handling explicit and verify retention operations and partition counts on staging.

**Why**
Per `schema-partition-lifecycle`, partitioning is primarily lifecycle management; daily partitions match the 30-day hot-to-cold TTL move and 90-day delete, while monthly 1h partitions keep 400-day history compact. The advisor's partitioning framework recommends monthly partitions as a common balance for observability; daily is acceptable here because retention is short and partition count stays bounded (`derived`). Risk: `toDate(event_time)`/`toDate(bucket)` depends on server/session timezone if not explicit; TTL move/delete timing and cold-volume behavior should be verified.

**How**
- Ensure server timezone is UTC or use explicit timezone-aware expressions for partition keys and bucket generation; document `DateTime('UTC')` display conventions.
- Keep `PARTITION BY toDate(event_time)` for detail (≈90 active partitions) and `toDate(bucket)` for 1m (≈45), `toYYYYMM(bucket)` for 1h (~14 per 400d). Monitor with `system.parts`.
- Confirm `TO VOLUME 'cold'` and `DELETE` TTL behavior on replicated tables and S3 disk policy; measure cold read latency.
- Verify TTL expressions use the same units/time semantics as event timestamps; avoid non-deterministic functions in TTL expressions.
- Note partition count grows with shards/replicas; alert on high active part counts per partition.

**Category:** official for lifecycle partitioning; derived for daily-vs-monthly choice and timezone hygiene  
**Confidence:** high  
**Source:**
- Per `schema-partition-low-cardinality`, `schema-partition-lifecycle`, `schema-partition-query-tradeoffs`
- https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key
- https://clickhouse.com/docs/partitions
- `decision-partitioning-timeseries`

**Validation**
- `SELECT partition, count() AS parts, sum(rows), formatReadableSize(sum(bytes_on_disk)) FROM system.parts WHERE active AND table = 'http_events' GROUP BY partition ORDER BY partition`
- Verify partition pruning with `EXPLAIN` and confirm TTL moves older parts to cold volume in staging.
- Test around midnight UTC with synthetic events spanning the boundary.

---

### 7. Validate LowCardinality and type choices against real cardinality

**Status:** Documented in v1.1 README; cardinality measurement and possible `pod_name` type change remain open.

**What**
Measure distinct counts before keeping `LowCardinality` on potentially high-cardinality dimensions, especially `pod_name`; retain semantic Nullable fields and confirm numeric widths.

**Why**
Per `schema-types-lowcardinality`, use `LowCardinality` for repeated strings with <10K unique values and regular `String` above that. `pod_name` over 90 days can exceed 10K in large clusters; label-derived `gateway_name` and gateway-provided `route`/`service` can also violate the assumption if unvalidated. Per `schema-types-avoid-nullable`, current Nullable usage is semantically justified and should not be replaced with 0 sentinels. Per `schema-types-minimize-bitwidth`, most widths fit; verify `bytes_sent UInt64` and duration `UInt32` limits are intentional.

**How**
- Run `uniq()`/dictionary-size checks on staging/production samples for `pod_name`, `gateway_name`, `namespace`, `service`, `route`, `container`, `response_flags`.
- Switch fields exceeding the threshold to `String` (or validate/enforce bounded values at producer/Vector).
- Keep `authority`, `path`, `user_agent`, `referer`, `request_id`, and `x_forwarded_for` as non-`LowCardinality` strings due to cardinality/attacker control.
- Keep `Nullable` for `bytes_received`, `duration_ms`, `upstream_ms`, `client_ip`; do not introduce 0 sentinels for missing latency.
- Verify `DateTime64(3)` is needed for millisecond precision and check codec effectiveness from `system.columns` compressed sizes.
- Verify `schema_version` and `response_flags` semantics; if sets are truly finite, consider Enum only if it improves validation/clarity and evolution is managed.

**Category:** official for type/cardinality/Nullable rules; derived for applying thresholds to this schema  
**Confidence:** high  
**Source:**
- Per `schema-types-native-types`, `schema-types-minimize-bitwidth`, `schema-types-lowcardinality`, `schema-types-avoid-nullable`, `schema-types-enum`
- https://clickhouse.com/docs/best-practices/select-data-types

**Validation**
- Query `uniq()` on sample partitions and check `LowCardinality` dictionary size in `system.columns`/`system.parts`.
- Compare compressed bytes/event before/after any type change on representative data.
- Add parser tests that reject out-of-range values before they reach ClickHouse.

---

### 8. Verify insert batching, part creation, and ingestion format

**Status:** Documented in v1.1 README; load-test measurement remains open.

**What**
Keep Kafka Engine + MV, but measure actual rows per insert and part-creation rate, and benchmark a binary encoding if ingestion CPU becomes a bottleneck.

**Why**
Per `decision-ingestion-strategy`, Kafka Engine + MV is appropriate (`derived`) for decoupled, bursty, replayable ingestion from multiple Vector agents. Per `insert-batch-size`, each insert creates a part; `kafka_max_block_size = 65536` is only an upper bound and low-volume partitions/consumer threads may still produce small parts. `JSONEachRow` is easy to operate but higher CPU/size than binary formats; switching format is workload-dependent (`field`).

**How**
- Monitor `system.parts` active part count and insert rate per table/partition, Kafka consumer lag and errors in `system.kafka_consumers`, and merge activity.
- Tune `kafka_num_consumers` per node against actual partition count; do not exceed useful parallelism; confirm total consumers across nodes.
- If parts/CPU/network become bottlenecks, benchmark `JSONEachRow` versus Protobuf/Avro/schema-registry with the same canonical field names and a new schema version; Native-like binary formats are not directly available through Kafka Engine JSON without a custom consumer, so evaluate the trade-off before building one.
- Keep per-environment topics separate to isolate blast radius, retention, and consumer-group mistakes.

**Category:** derived for Kafka Engine + MV fit; field for batch/format tuning heuristics  
**Confidence:** high for measurement requirements; medium for format optimization  
**Source:**
- Per `insert-batch-size`, `query-mv-incremental`
- https://clickhouse.com/docs/engines/table-engines/integrations/kafka
- https://clickhouse.com/docs/best-practices/selecting-an-insert-strategy
- `decision-ingestion-strategy`

**Validation**
- Run load tests at expected and peak throughput; record parts created/hour, rows/insert, CPU per ingested MB, and query latency.
- Confirm `kafka_num_consumers × ClickHouse nodes <=` useful partition parallelism.
- Compare ingestion CPU/bytes with JSONEachRow baseline before changing codec.

---

### 9. Size rollup states and fix query routing semantics

**Status:** Capacity math and query routing documented/fixed in v1.1 README/queries; rollup state measurement and routing threshold tuning remain open.

**What**
Measure rollup row/state growth from `quantiles` states and route queries by time range without double-counting boundaries; fix the capacity formula.

**Why**
Per `query-mv-incremental`, incremental rollups are correct for repeated aggregations, but each `AggregatingMergeTree` row carries quantile state; high-dimension × per-minute groups can make states and row counts larger than expected. The capacity paragraph also had an arithmetic error: at 1,000 req/s × 200 bytes × RF=3, storage is ~51.8 GB/day total across replicas (17.3 GB/day per replica), consistent with ~1.55 TB/30 days.

**How**
- Measure compressed bytes/event and rollup bytes/day per dimension cardinality; include rollup storage and Kafka RF in the cost model.
- If quantile state cost is material, consider fewer quantiles, splitting high-cardinality dimensions, or `quantileTiming` after validating accuracy; do not switch blindly.
- Set query routing thresholds by measured scan cost: keep 1m rollups for recent/short windows (starting point <=24–72 hours), use 1h beyond that, and handle ranges crossing 45 days with explicit non-overlapping bounds/union logic at the API layer.
- Quantile queries now wrap `quantilesMerge` in subqueries before indexing; latency outputs include coverage counts so Kong's null durations are not mistaken for fast requests.
- Update cookbook queries for cluster/environment/gateway filters.

**Category:** derived for rollup sizing and arithmetic; field for specific routing thresholds and quantile strategy  
**Confidence:** high for capacity correction; medium for routing thresholds until benchmarked  
**Source:**
- Per `query-mv-incremental`, `schema-pk-filter-on-orderby`
- https://clickhouse.com/docs/best-practices/use-materialized-views
- https://clickhouse.com/docs/use-cases/time-series/basic-operations
- `decision-real-time-preaggregation`

**Validation**
- Load-test at 1×, 5×, and 10× expected traffic; measure rollup bytes/day, state sizes, merge time, and query latency.
- Verify rollup sum over a bounded window equals `FINAL` detail count for the same window (accounting for documented duplicate caveat).
- Benchmark query latency at 1m versus 1h routing boundaries and confirm no overlapping-bucket double count.

---

### 10. Tighten privacy, security, and operational hygiene

**Status:** Partially documented/capped in v1.1; referer query stripping, column TTL/hashing, deployment config injection, and DLQ retention/ACL changes remain open.

**What**
Reduce stored sensitive/high-cardinality data, protect DLQ data, and make Vector deployment metadata explicit.

**Why**
The design says query strings are not ingested, but `referer` often contains full URLs with query strings/tokens; `x_forwarded_for`, IPs, and user agents are personal data in some jurisdictions. DLQ raw lines retain full access logs. Hardcoded `cluster`/`region`/`environment` values in Vector invite silent mislabeling across deployments. These are derived from the stated security goals and documented TTL/access-control capabilities.

**How**
- Strip or truncate query strings from `referer` in Vector; consider hashing/truncating IPs for long-retention use or shorter column-level TTL (verify column TTL semantics on 25.8).
- Give DLQ topic a short retention and restricted ACLs; include `dlq_time`, `parser_version`, and failure reason in DLQ metadata.
- Inject cluster/region/environment from deployment config (Helm/env/downward API), never hardcoded defaults; validate non-empty and allowed values.
- Revisit `read_from: beginning` for a fresh deployment to avoid accidental historical backfill into rollups; decide explicitly per rollout.
- Keep TLS/SASL credentials in secrets; restrict Grafana to read-only profile; enforce query timeouts/memory limits/row policies for tenant isolation.

**Category:** derived for privacy/lifecycle controls; field for specific retention/truncation policies  
**Confidence:** medium  
**Source:**
- ClickHouse MergeTree TTL documentation
- Vector `kubernetes_logs` and Kafka sink documentation
- Field note: retention/hashing choices are heuristic and depend on privacy requirements and investigation needs; validate with security/compliance owners.

**Validation**
- Inspect sample ingested events to confirm no query strings or auth headers exist; test long/escaped referer and UA handling.
- Check DLQ ACLs, retention, and query access.
- Deploy staging with wrong/missing cluster env values and verify startup validation or labels fail closed.

---

### 11. Use gateway metrics as an independent alerting path and structured emission as target architecture

**Status:** Documented in v1.1 README/decision table; metric reconciliation/dashboards and structured emission rollout remain open.

**What**
Complement the log pipeline with gateway Prometheus metrics for paging/SLO alerts, and plan toward structured/OTel log emission instead of relying on regex log scraping as the primary contract.

**Why**
The log pipeline is at-least-once, can lose lines during Vector crashes/rotation, and cannot provide Kong latency/upstream signals from combined logs. Gateway metrics already expose request rate, 5xx ratio, and latency histograms (where available), making them better for baseline RED/SLO alerts. Logs remain valuable for drilldown, cross-gateway correlation, and high-cardinality investigation. The advisor's `decision-real-time-preaggregation` also supports a dual-path approach for hot dashboards/alerts (`derived`).

**How**
- Build alerts/dashboards for SLOs on gateway metrics; use ClickHouse rollups for cross-gateway analytics, historical trends, and drilldown; reconcile counts on a schedule.
- Add structured logging/OTel/Envoy ALS as future primary source where supported; keep Vector normalization as contract layer.
- Keep synthetic checks and freshness alerts (`now() - max(bucket)` plus processing lag) and alert on DLQ/error rate, Kafka lag, `system.kafka_consumers` errors, and part count.
- Treat Kong latency alerts as unavailable until structured enrichment is live and coverage queries confirm non-null percentages.

**Category:** field (heuristic operational strategy; partially supported by official observability/dual-path guidance)  
**Confidence:** medium/heuristic  
**Source:**
- `decision-real-time-preaggregation` (dual-path guidance)
- https://clickhouse.com/docs/use-cases/time-series/basic-operations
- Envoy access logging and Kong observability/logging documentation
- Field disclaimer: the tradeoff between metrics and logs depends on SLO strictness, gateway edition/version, and existing monitoring stack; validate coverage with production metrics.

**Validation**
- Compare 5-minute rollup request counts against Envoy/Kong metrics per gateway; define an acceptable discrepancy threshold and alert if exceeded.
- Verify alert runbook does not depend solely on logs for critical paging.
- Confirm coverage query shows Kong timing fields at expected percentages only after enrichment rollout.

---

## Recommended Implementation Order

1. **Before production DDL (implemented in v1.1, validate on staging):** Add `cluster`, `environment`, `gateway_name` (and tenant if needed) to rollup tables/MVs and detail key; add coverage/freshness counters to rollups; verify `EXPLAIN indexes = 1` and sample query results.
2. **Before traffic ingestion:** Finish Vector validation/DLQ hardening and ClickHouse error handling; add schema-version gating and contract integration test.
3. **Before Kong comparison dashboards:** Land structured Kong log profile; keep combined logs explicitly degraded; implement trusted-proxy/client-IP model.
4. **Before scaling:** Measure rows/insert, parts/hour, rollup bytes/day, and compressed bytes/event; tune partitioning/rollup quantiles/routing thresholds from measurements; decide MV failure policy.
5. **Ongoing:** Add dual-path metric alerting, privacy/TTL controls, and operational runbooks for DLQ, Kafka lag, part counts, and MV failures.
