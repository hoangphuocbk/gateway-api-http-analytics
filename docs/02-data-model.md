# Data model and gateway normalization

This document covers the data contract, the decision to unify Kgateway and Kong
traffic in ClickHouse, and the layout of detail and rollup data. The ClickHouse
mechanics are in
[03-clickhouse-configuration.md](03-clickhouse-configuration.md). Vector parsing
and validation are in
[04-vector-configuration.md](04-vector-configuration.md).

## 1. Decision summary

**The core analytics model is unified.** Vector normalizes Kgateway and Kong
events into one canonical event contract and publishes them to Kafka. The
events load into one set of ClickHouse tables. `gateway_type` is a dimension,
not a table split.

What is **not** unified:

- Parsing is gateway-specific. Kgateway uses its Envoy JSON format. Kong uses
  combined-log parsing today and is expected to move to a structured profile.
- Fields that one gateway does not emit are nullable or empty. Coverage counters
  expose these fields. The model does not fabricate values.
- A future raw or structured archive may be kept per gateway (or per format) if
  compliance, forensic replay, or source-specific fields require it.

The detailed trade-off is in the next section.

## 2. Unified vs gateway-separated data

### 2.1 Options

| Option | Shape | Strengths | Costs |
|---|---|---|---|
| A. Fully separate | Separate topic(s), detail tables, rollup tables, and query surfaces per gateway | Exact per-gateway semantics. Independent evolution. No nullable mismatch | Cross-gateway comparisons require unions/joins. Duplicate MVs and schema changes. Dashboard logic branches per gateway |
| B. Unified core (chosen) | One canonical event, one Kafka topic family, one detail table, shared rollup tables, `gateway_type` dimension | One query surface. Cross-gateway analytics. One retention/backfill model. Common dimensions | Missing fields are nullable/empty. You must add source-specific diagnostics carefully. Gateway differences must be explicit in dashboards |
| C. Unified core + separate raw/extension | Unified analytics tables plus an optional per-gateway raw/extension table or archive | Keeps the query surface simple while preserving source-specific fidelity | More storage/pipelines. Possible data drift between core and extension. Not needed for the core use cases yet |

### 2.2 Decision and rationale

The main use cases are cross-gateway analytics and incident investigation:

- "Are 5xx rates rising for the orders service across Kong and Kgateway?"
- "Which gateway is responsible for the latency regression on this route?"
- "What changed in the last 15 minutes?"
- "Which upstreams are failing, and with what error class?"

A split model would make every one of those queries a union across tables with
different schemas. It would also duplicate rollup definitions. A unified
contract also makes the Kafka topic and ClickHouse ingestion path simpler.
There is one schema version, one consumer group, one set of MVs, and one
retention/backfill policy.

The unified model is appropriate only if you treat missing data honestly:

- Kong timing is `NULL`, not `0`.
- Coverage counters show what percentage of requests actually reported duration,
  upstream time, route, request ID, bytes received, and client IP.
- Dashboards and alerts must not compare Kong latency with Kgateway latency
  while Kong duration coverage is zero.

### 2.3 What stays gateway-specific

- **Adapters.** Vector chooses a parser profile from the pod label
  (`gateway-type`), maps fields, validates ranges, and sends parse failures to a
  DLQ.
- **Field availability.** Envoy `response_flags` and `response_code_details`
  exist for Kgateway. Kong combined provides neither. Kong route, service,
  request ID, and timings require structured logging or a custom format.
- **Source format identity.** The current schema records `gateway_type` and
  `schema_version`. A future schema should add `log_format` and
  `parser_version`. These fields distinguish Kong combined records from
  structured JSON records without guesswork (see open items below).
- **Optional raw archive.** Some fields are intentionally not modeled. If a use
  case needs the original line or those fields, put that in an external archive
  or a separate versioned table. Do not weaken the analytical contract
  for one-off fields.

### 2.4 When to revisit

Reconsider the unified model if:

- one gateway needs an incompatible lifecycle or tenant isolation model.
- gateway-specific compliance rules require separate retention or access.
- source-specific queries become the dominant workload and nullable fields make
  them error-prone.
- exact deduplication or enrichment needs a per-gateway stream processing stage.

Any move to separate tables is a schema/DDL migration, not a documentation
change.

## 3. Source coverage and gateway mapping

### Source comparison

| Signal | Kgateway (supplied format) | Kong combined | Handling |
|---|---|---|---|
| event time | `start_time` | `$time_local` | parsed to UTC |
| method/path/protocol | yes | from `$request` | path query string stripped |
| status | `response_code` | `status` | validated to 100-599 |
| bytes sent | `bytes_sent` | `body_bytes_sent` | body bytes, comparable in intent |
| bytes received | `bytes_received` | **no** | Kong `NULL` |
| total duration | `total_duration` (ms) | **no** | Kong `NULL` unless enriched |
| upstream duration | `resp_backend_service_time` | **no** | Kong `NULL` unless enriched |
| upstream error classification | `response_flags`, optional `response_code_details` | **no** | Kong empty unless enriched |
| client IP | no downstream address in supplied format. XFF exists | `remote_addr` | add Envoy downstream operator. Otherwise treat XFF fallback as explicitly untrusted |
| route | not in supplied format. Optional `%ROUTE_NAME%` | **no** | add operator / structured Kong |
| backend service | `backendCluster` | **no** | Kgateway populated. Kong empty unless enriched |
| request ID | `X-Request-ID` | **no** | Kong empty unless enriched |

### Kgateway mapping

The reference Vector profile maps:

| Kgateway JSON key | Canonical field | Notes |
|---|---|---|
| `start_time` | `event_time` | RFC3339/UTC. Parsed with timestamp format |
| `method` | `method` | |
| `path` | `path` | split at `?`. Query string dropped |
| `protocol` | `protocol` | |
| `response_code` | `status` | 100-599. Invalid records go to DLQ |
| `bytes_sent` | `bytes_sent` | |
| `bytes_received` | `bytes_received` | nullable |
| `total_duration` | `duration_ms` | milliseconds |
| `resp_backend_service_time` | `upstream_ms` | nullable. Missing/`-` -> `NULL` |
| `response_flags` | `response_flags` | `-` -> empty |
| `bytes_received`, `req_x_forwarded_for`, `user_agent`, `request_id`, `authority` | corresponding fields | XFF retained for diagnostics |
| `backendCluster` | `service` and `upstream_cluster` | raw Envoy cluster name. Normalize if needed |
| `backendHost` | `upstream_host` | actual peer |
| optional `route_name` | `route` | recommended addition |
| optional `downstream_remote_address` | `client_ip` | recommended addition. Otherwise XFF fallback |
| optional `response_code_details` | `response_code_details` | recommended addition |

Recommended additions to the Kgateway JSON format:

```yaml
route_name: "%ROUTE_NAME%"
downstream_remote_address: "%DOWNSTREAM_REMOTE_ADDRESS_WITHOUT_PORT%"
response_code_details: "%RESPONSE_CODE_DETAILS%"
```

If the downstream address is absent, the parser falls back to the first XFF
value and marks `client_ip_source = xff_first`. Do not treat that value as
authoritative for abuse blocking without a trusted-proxy model.

### Kong mapping

The current profile supports the classic Nginx combined shape, with optional
trailing quoted XFF:

```text
$remote_addr - $remote_user [$time_local] "$request" $status $body_bytes_sent "$http_referer" "$http_user_agent" ["$http_x_forwarded_for"]
```

Mapped fields:

- peer address -> `client_ip` / `client_ip_source = remote_addr`.
- request line -> `method`, `path` (query stripped), `protocol`.
- status -> `status`. body bytes -> `bytes_sent`.
- referer and user agent -> canonical fields. `-` becomes empty.
- optional XFF -> `x_forwarded_for`.
- total duration, upstream duration, bytes received, route, service, request ID,
  authority, response flags, and response-code details -> absent/`NULL`/empty.

### Structured Kong target (not implemented in the reference parser)

The parity path uses structured Kong logging, for example a Kong `file-log` or
`http-log` JSON plugin, or OpenTelemetry logging depending on edition/version.
The target profile should map:

- request/upstream latency into `duration_ms` / `upstream_ms`.
- route and service identity into `route` / `service`.
- request ID into `request_id`.
- request length into `bytes_received` (and document whether it includes
  headers).
- upstream status/address/failure details into fields that have equivalent
  semantics.
- authority/Host into `authority`.
- optional trusted client address info into `client_ip` with an explicit source.

A structured profile needs a new schema version and a `log_format` /
`parser_version` field. Until that exists, combined Kong records are a degraded
fallback, not a parity source.

### Escaping and field caps

- Vector strips query strings from `path` and from `referer` (query and
  fragment).
- The current Kong regex does not unescape escaped characters in user agent or
  referer beyond what the regex captures. Structured logging is the preferred
  alternative. This is a known limitation.
- Vector caps unbounded attacker-influenced strings before Kafka.
  [04-vector-configuration.md](04-vector-configuration.md) documents the caps.

## 4. Canonical event contract

The canonical DDL is [sql/01_schema.sql](../sql/01_schema.sql). The current
schema version is `1`.

| Group | Fields | Purpose / notes |
|---|---|---|
| Identity/time | `event_id`, `event_time`, `ingest_time`, `schema_version` | `event_id` is UUIDv7 from Vector. `event_time` is gateway time in UTC. The ClickHouse MV sets `ingest_time` |
| Deployment identity | `cluster`, `region`, `environment`, `gateway_name`, `namespace`, `gateway_type` | Deployment configuration/labels must populate these fields. `gateway_type` is `kgateway` or `kong` |
| Runtime identity | `pod_name`, `pod_uid`, `container` | Investigation/diagnostics. Not rollup dimensions |
| Routing/HTTP | `route`, `service`, `method`, `authority`, `path`, `protocol`, `status`, `bytes_sent`, `bytes_received`, `duration_ms`, `upstream_ms`, `response_flags`, `response_code_details` | `bytes_received`, `duration_ms`, `upstream_ms` nullable. Path query-stripped |
| Diagnostics | `request_id`, `user_agent`, `referer`, `client_ip`, `client_ip_source`, `x_forwarded_for`, `upstream_cluster`, `upstream_host` | Client IP nullable. XFF retained. Referer query-stripped |

Key semantics:

- **Durations** are milliseconds. Kong combined records are `NULL`, not zero.
- **`bytes_sent`** is the gateway's body-bytes-sent value in both profiles. If
  Kong enrichment uses `$request_length` for `bytes_received`, it includes
  request line/headers. It is not strictly comparable to Envoy body bytes.
  Document and label the value before comparing.
- **`service`** takes the Envoy `backendCluster` value for Kgateway. It is
  empty for current Kong combined logs. Normalize the cluster name in Vector if
  your dashboards need clean service names.
- **`route`** is empty unless `%ROUTE_NAME%` (Kgateway) or structured Kong
  metadata is present.
- **`client_ip_source`** records provenance: `remote_addr`, `xff_first`, or
  `unknown`. All records with `xff_first` need an explicit trust decision before
  you use them for abuse controls.
- **`authority`** is not populated for Kong combined logs (Host is not a
  standard combined field) and is not a rollup dimension. The schema stores the
  field as a plain string because the value is untrusted and has high
  cardinality.
- **No dynamic JSON or map column.** Unknown fields require a deliberate schema
  version and migration.
- **No request/response bodies, cookies, auth headers, or query strings.**
  The reference Vector config implements referer query/fragment stripping.

### Nullable vs empty

The schema reserves nullable columns for measurements/metadata that can
genuinely be absent:

- `bytes_received`
- `duration_ms`
- `upstream_ms`
- `client_ip`

Strings that may be unavailable are empty strings (`route`, `service`,
`request_id`, `response_flags`, `response_code_details`, `authority`, etc.).
Do not replace missing latency with `0`. Do not use empty strings as a
substitute for "gateway does not support this signal" in dashboards. Use the
coverage counters.

## 5. Storage layout

Target deployment: ClickHouse 26.11.20.21, 3 nodes, 1 shard, 3 replicas, local
disks only. Each node stores a full replica of all tables; local disks are the
only storage.

| Data | Engine | Partition | Default retention | Purpose |
|---|---|---|---|---|
| `http_events` detail | `ReplicatedReplacingMergeTree` | day | 90 days on local disks | request investigation, path/client drilldown, coverage recovery |
| `http_rollup_1m` | `ReplicatedAggregatingMergeTree` | day | 45 days | alerts, short-window dashboards, coverage/freshness |
| `http_rollup_1h` | `ReplicatedAggregatingMergeTree` | month | 400 days | weekly/monthly trends, capacity, long-term history |
| `http_events_ingest_errors` | `ReplicatedMergeTree` | day | 30 days | ClickHouse parse errors + raw message. Restricted access |
| `http_events_quarantine` | `ReplicatedMergeTree` | day | 30 days | Events with an unexpected `schema_version` |
| Kafka source topic | broker topic | - | 7-14 days (deployment choice) | buffer and replay |

The defaults retain detail for a bounded recent period while keeping long-term
pre-aggregates. The full 90-day detail data set is stored on local disks on each of
the three nodes. Tune retention to local disk capacity and
compliance requirements.

### Detail sort key and partitions

Current detail sort key:

```text
(cluster, environment, gateway_type, namespace, service, event_time, route, event_id)
```

Why this order:

- `cluster` and `environment` isolate deployments and must be filtered in
  detail queries.
- `gateway_type`, `namespace`, and `service` support the main investigation
  path.
- `event_time` precedes `route` so a service + time query can use the primary
  index without knowing the route.
- `route` follows time. A route equality filter is a residual predicate inside a
  known service/time window. A route-only time query (without service) is not a
  primary-key prefix.
- `event_id` is present for best-effort ReplacingMergeTree deduplication.

**`gateway_name` is intentionally not in the detail sort key.** Putting
`gateway_name` before `event_time` would break the service + time prefix for
queries that do not know the logical gateway. Putting it after `event_time`
would not help filtering. The rollups include `gateway_name` as a dimension, and
detail queries can still filter on it as a non-key column. Revisit this if query
logs show that most detail access always scopes a gateway. Changing the key
requires a new table/version, because `ORDER BY` is immutable.

**Route-only time queries are a deliberate limitation.** The current key
prioritizes service + time because that is the access path used by the cookbook
and the most common incident drilldown. A query that filters a route and a time
window but not its service scans more of the service partitions. The intended
workarounds are:

- Include the known service in route detail queries.
- Use the rollups for route trends.
- Add a projection/versioned table if route-only detail becomes a first-class
  requirement.

This is a documented trade-off; the key does not serve every access path equally.

**Existing tables do not migrate automatically.** `CREATE TABLE IF NOT EXISTS`
does not change an existing `ORDER BY`, column type, or TTL. The DDL targets a
fresh deployment. If an earlier table already exists, create a versioned table
or run an explicit migration. Do not assume rerunning the file applies the new
key or type.

`PARTITION BY toDate(event_time)` gives daily partitions. With 90 days of detail,
that is a bounded number of partitions. The 1h rollup uses monthly partitions,
so 400 days remains compact. All time expressions are UTC.

TTL:

```sql
TTL toDateTime(event_time) + INTERVAL 90 DAY DELETE
```

All tables are local-disk only. Size each node for the full 90-day detail set,
the rollups, and merge/index headroom; the three replicas each hold the complete
data set.

### Rollup dimensions and states

Both rollups group by:

```text
(bucket, cluster, environment, gateway_type, namespace, gateway_name,
 service, route, method, status, response_flags)
```

They store:

- additive counts and byte sums (`requests`, `bytes_sent`, `bytes_received`,
  `bytes_received_requests`, latency/upstream counts).
- coverage counters (`route_present_requests`,
  `request_id_present_requests`, `client_ip_present_requests`).
- freshness maxima (`max_event_time`, `max_ingest_time`).
- latency/upstream sums and quantile states
  (`quantiles(0.5, 0.95, 0.99)`).

High-cardinality diagnostics (path, authority, user agent, referer, request ID,
client IP) are not rollup dimensions. Client/IP use cases need a separate
short-retention rollup if you require continuous top-talker monitoring. The core
rollups do not provide it.

### Materialized views, backfill, and duplicates

Data flow:

```text
Kafka table -> http_events_mv -> http_events
http_events -> http_rollup_1m_mv -> http_rollup_1m
http_events -> http_rollup_1h_mv -> http_rollup_1h
```

The MVs are insert-triggered. They do not backfill existing data, and they do not
fire on background merges. Backfill historical rollups with an explicit
`INSERT ... SELECT` over deduplicated detail (or a bounded `FINAL` selection)
when replay duplicates are plausible.

Duplicate behavior:

- `ReplacingMergeTree` deduplicates only rows with the same sorting key within
  the same partition, at merge time.
- Rollup MVs count every insert. They count a duplicate event twice even if a
  later merge removes the detail duplicate. Rollups are not idempotent.
- Do not use rollups for billing or legal counts.

### Query routing

- Short/recent windows: start with `http_rollup_1m` (for example <=24-72 hours).
  Tune from measured scan cost.
- Longer windows: `http_rollup_1h` up to 400 days.
- Ranges crossing the 1m retention boundary must use non-overlapping bounds. Do
  not sum both tables over the same buckets.
- Detail: only with a bounded time range and selective deployment/service
  filters. Global time-only detail scans are deliberately not the primary path.
- Request lookup: include known `gateway_type`/`namespace`/`service` filters so
  `event_time` is the next key prefix. Also include the `request_id` bloom
  filter. First measure query logs. If a global request-ID lookup (without
  deployment/service context) is a first-class requirement, add a time-first
  projection or a dedicated lookup table. Do not rely on the bloom filter alone.

## 6. Common use cases and query patterns

| Question | Table / path | Notes |
|---|---|---|
| Are 5xx errors rising? | 1m rollup by deployment/gateway/service/route/status | use minimum request volume |
| Which routes are worst? | 1h rollup with error rate and latency quantiles | filter cluster/environment |
| Is this a timeout, no-healthy-upstream, or connect failure? | response flags/status in 1m rollup or detail | Kgateway only until Kong enrichment exists |
| Is latency gateway or upstream? | compare duration and upstream duration | Kgateway only until Kong enrichment exists |
| Which request failed? | detail by `request_id` with deployment/time filters | bounded window. Bloom index |
| Which paths are failing? | detail by deployment + service + time, group by path | current key supports service + time |
| Top clients / abuse | detail with bounded filters, or a dedicated client rollup | core rollups exclude IP. Kong combined lacks service |
| Traffic/bandwidth trend | 1h rollup | long-term history |
| Coverage/freshness | 1m rollup using coverage counters and maxima | avoid detail time-only scans |

The executable queries are in [sql/02_queries.sql](../sql/02_queries.sql).
Query 8 uses Kgateway records, whose `service` field is populated. Kong combined
logs emit an empty service, so the example documents that limitation; a
dedicated client rollup remains an open design option.

## 7. Data quality, evolution, and open items

### Data quality signals

- **Coverage counters** in the 1m/1h rollups show percentages for duration,
  upstream duration, bytes received, route, request ID, and client IP.
- **Freshness maxima** (`max_event_time`, `max_ingest_time`) expose event-to-
  ingest lag. `max(bucket)` gives a bucket-start staleness view.
- **DLQ rate and reasons** expose parser/validation failures.
- **Schema version enforcement.** The ingest MV enforces `schema_version`:
  only version 1 enters the detail/rollup path. The ingest MV captures other
  versions in `http_events_quarantine`. Kafka stream error mode captures
  ClickHouse parse failures in `http_events_ingest_errors`. The setup ordering of
  these MVs still needs staging validation.
- **Row counts / parts** detect ingestion gaps and small-insert problems.

### Schema evolution

- Add columns additively with defaults. Never rename or repurpose an existing
  column.
- Changing an MV definition is a new versioned table/MV plus backfill, not an
  in-place edit of a deployed definition.
- Changing `ORDER BY` requires a new table/version. Plan the key before
  production data exists. Remember that `CREATE TABLE IF NOT EXISTS` will not
  migrate an existing table.
- Planned fields for distinguishing source profiles: `log_format` and
  `parser_version`. These are not in v1.1 yet.
- A structured Kong profile and `log_format`/`parser_version` fields are the
  main schema evolutions to schedule next.

### Open data questions

1. What retention do raw/source logs need compared with aggregates? Compliance
   may require an external archive rather than a longer ClickHouse TTL.
2. Is there a tenant or team dimension distinct from the gateway pod namespace?
   If yes, add a bounded dimension and row policies before onboarding shared
   gateways.
3. Do you require continuous client/IP analysis? If yes, add a short-retention
   client rollup rather than scanning detail.
4. Should `gateway_name` become part of the detail key? The current decision is
   no. Validate against real query logs.
5. Which Kong edition/version and logging mechanism can provide a structured
   profile? That determines when Kong parity is possible.
6. Do existing v1 tables need migration to the current key, types, and MVs?
   You need versioned tables or an explicit migration plan. Rerunning DDL with
   `IF NOT EXISTS` is not sufficient.

## Related documents

- [Architecture overview](01-architecture.md)
- [ClickHouse configuration](03-clickhouse-configuration.md)
- [Vector configuration](04-vector-configuration.md)
- [ClickHouse schema](../sql/01_schema.sql)
- [Query cookbook](../sql/02_queries.sql)
