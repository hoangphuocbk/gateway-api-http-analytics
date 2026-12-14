# Data model and gateway normalization

This document covers the data contract, the decision to unify Kgateway and Kong
traffic in ClickHouse, and the layout of detail and rollup data. The ClickHouse
mechanics are in
[03-clickhouse-configuration.md](03-clickhouse-configuration.md); Vector parsing
and validation are in
[04-vector-configuration.md](04-vector-configuration.md).

## 1. Decision summary

**The core analytics model is unified.** Kgateway and Kong events are normalized
by Vector into one canonical event contract, published to Kafka, and loaded into
one set of ClickHouse tables. `gateway_type` is a dimension, not a table split.

What is **not** unified:

- Parsing is gateway-specific. Kgateway uses its Envoy JSON format; Kong uses
  combined-log parsing today and is expected to move to a structured profile.
- Fields that one gateway does not emit are nullable or empty and are exposed
  through coverage counters. The model does not fabricate values.
- A future raw or structured archive may be kept per gateway (or per format) if
  compliance, forensic replay, or source-specific fields require it.

The detailed trade-off is in the next section.

## 2. Unified vs gateway-separated data

### 2.1 Options

| Option | Shape | Strengths | Costs |
|---|---|---|---|
| A. Fully separate | Separate topic(s), detail tables, rollup tables, and query surfaces per gateway | Exact per-gateway semantics; independent evolution; no nullable mismatch | Cross-gateway comparisons require unions/joins; duplicate MVs and schema changes; dashboard logic branches per gateway |
| B. Unified core (chosen) | One canonical event, one Kafka topic family, one detail table, shared rollup tables, `gateway_type` dimension | One query surface; cross-gateway analytics; one retention/backfill model; common dimensions | Missing fields are nullable/empty; source-specific diagnostics must be added carefully; gateway differences must be explicit in dashboards |
| C. Unified core + separate raw/extension | Unified analytics tables plus an optional per-gateway raw/extension table or archive | Keeps the query surface simple while preserving source-specific fidelity | More storage/pipelines; possible data drift between core and extension; not needed for the core use cases yet |

### 2.2 Decision and rationale

The main use cases are cross-gateway analytics and incident investigation:

- "Are 5xx rates rising for the orders service across Kong and Kgateway?"
- "Which gateway is responsible for the latency regression on this route?"
- "What changed in the last 15 minutes?"
- "Which upstreams are failing, and with what error class?"

A split model would make every one of those queries a union across tables with
different schemas and would duplicate rollup definitions. A unified contract
also makes the Kafka topic and ClickHouse ingestion path simpler: there is one
schema version, one consumer group, one set of MVs, and one retention/backfill
policy.

The unified model is appropriate only if missing data is treated honestly:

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
  exist for Kgateway; Kong combined provides neither. Kong route/service/request
  ID and timings require structured logging or a custom format.
- **Source format identity.** The current schema records `gateway_type` and
  `schema_version`. A future schema should add `log_format` and `parser_version`
  so Kong combined and structured JSON records are distinguishable without
  guesswork (see open items below).
- **Optional raw archive.** If a use case needs the original line or fields that
  are intentionally not modeled, put that in an object-storage archive or a
  separate versioned table. Do not weaken the analytical contract for
  one-off fields.

### 2.4 When to revisit

Reconsider the unified model if:

- one gateway needs an incompatible lifecycle or tenant isolation model;
- gateway-specific compliance rules require separate retention or access;
- source-specific queries become the dominant workload and nullable fields make
  them error-prone;
- a per-gateway stream processing stage is needed for exact deduplication or
  enrichment.

Any move to separate tables is a schema/DDL migration, not a documentation
change.

## 3. Source coverage and gateway mapping

### Source comparison

| Signal | Kgateway (supplied format) | Kong combined | Handling |
|---|---|---|---|
| event time | `start_time` | `$time_local` | parsed to UTC |
| method/path/protocol | yes | from `$request` | path query string stripped |
| status | `response_code` | `status` | validated to 100-599 |
| bytes sent | `bytes_sent` | `body_bytes_sent` | body bytes; comparable in intent |
| bytes received | `bytes_received` | **no** | Kong `NULL` |
| total duration | `total_duration` (ms) | **no** | Kong `NULL` unless enriched |
| upstream duration | `resp_backend_service_time` | **no** | Kong `NULL` unless enriched |
| upstream error classification | `response_flags`, optional `response_code_details` | **no** | Kong empty unless enriched |
| client IP | no downstream address in supplied format; XFF exists | `remote_addr` | add Envoy downstream operator; otherwise XFF fallback is explicitly untrusted |
| route | not in supplied format; optional `%ROUTE_NAME%` | **no** | add operator / structured Kong |
| backend service | `backendCluster` | **no** | Kgateway populated; Kong empty unless enriched |
| request ID | `X-Request-ID` | **no** | Kong empty unless enriched |

### Kgateway mapping

The reference Vector profile maps:

| Kgateway JSON key | Canonical field | Notes |
|---|---|---|
| `start_time` | `event_time` | RFC3339/UTC; parsed with timestamp format |
| `method` | `method` | |
| `path` | `path` | split at `?`; query string dropped |
| `protocol` | `protocol` | |
| `response_code` | `status` | 100-599; invalid records go to DLQ |
| `bytes_sent` | `bytes_sent` | |
| `bytes_received` | `bytes_received` | nullable |
| `total_duration` | `duration_ms` | milliseconds |
| `resp_backend_service_time` | `upstream_ms` | nullable; missing/`-` -> `NULL` |
| `response_flags` | `response_flags` | `-` -> empty |
| `bytes_received`, `req_x_forwarded_for`, `user_agent`, `request_id`, `authority` | corresponding fields | XFF retained for diagnostics |
| `backendCluster` | `service` and `upstream_cluster` | raw Envoy cluster name; normalize if needed |
| `backendHost` | `upstream_host` | actual peer |
| optional `route_name` | `route` | recommended addition |
| optional `downstream_remote_address` | `client_ip` | recommended addition; otherwise XFF fallback |
| optional `response_code_details` | `response_code_details` | recommended addition |

Recommended additions to the Kgateway JSON format:

```yaml
route_name: "%ROUTE_NAME%"
downstream_remote_address: "%DOWNSTREAM_REMOTE_ADDRESS_WITHOUT_PORT%"
response_code_details: "%RESPONSE_CODE_DETAILS%"
```

If the downstream address is absent, the parser falls back to the first XFF
value and marks `client_ip_source = xff_first`. That value must not be treated as
authoritative for abuse blocking without a trusted-proxy model.

### Kong mapping

The current profile supports the classic Nginx combined shape, with optional
trailing quoted XFF:

```text
$remote_addr - $remote_user [$time_local] "$request" $status $body_bytes_sent "$http_referer" "$http_user_agent" ["$http_x_forwarded_for"]
```

Mapped fields:

- peer address -> `client_ip` / `client_ip_source = remote_addr`;
- request line -> `method`, `path` (query stripped), `protocol`;
- status -> `status`; body bytes -> `bytes_sent`;
- referer and user agent -> canonical fields; `-` becomes empty;
- optional XFF -> `x_forwarded_for`;
- total duration, upstream duration, bytes received, route, service, request ID,
  authority, response flags, and response-code details -> absent/`NULL`/empty.

### Structured Kong target (not implemented in the reference parser)

The parity path is structured Kong logging, for example a Kong `file-log` or
`http-log` JSON plugin, or OpenTelemetry logging depending on edition/version.
The target profile should map:

- request/upstream latency into `duration_ms` / `upstream_ms`;
- route and service identity into `route` / `service`;
- request ID into `request_id`;
- request length into `bytes_received` (and document whether it includes
  headers);
- upstream status/address/failure details into fields that have equivalent
  semantics;
- authority/Host into `authority`;
- optional trusted client address info into `client_ip` with an explicit source.

A structured profile needs a new schema version and a `log_format` /
`parser_version` field. Until that exists, combined Kong records are a degraded
fallback, not a parity source.

### Escaping and field caps

- Vector strips query strings from `path` and, since the review fix, from
  `referer` (query and fragment).
- The current Kong regex does not unescape escaped characters in user agent or
  referer beyond what the regex captures. Structured logging is the preferred
  fix; this is a known limitation.
- Unbounded attacker-influenced strings are capped in Vector before Kafka. The
  caps are documented in [04-vector-configuration.md](04-vector-configuration.md).

## 4. Canonical event contract

The canonical DDL is [sql/01_schema.sql](../sql/01_schema.sql). The current
schema version is `1`.

| Group | Fields | Purpose / notes |
|---|---|---|
| Identity/time | `event_id`, `event_time`, `ingest_time`, `schema_version` | `event_id` is UUIDv7 from Vector; `event_time` is gateway time in UTC; `ingest_time` is set by the ClickHouse MV |
| Deployment identity | `cluster`, `region`, `environment`, `gateway_name`, `namespace`, `gateway_type` | Must be populated by deployment configuration/labels; `gateway_type` is `kgateway` or `kong` |
| Runtime identity | `pod_name`, `pod_uid`, `container` | Investigation/diagnostics; not rollup dimensions |
| Routing/HTTP | `route`, `service`, `method`, `authority`, `path`, `protocol`, `status`, `bytes_sent`, `bytes_received`, `duration_ms`, `upstream_ms`, `response_flags`, `response_code_details` | `bytes_received`, `duration_ms`, `upstream_ms` nullable; path query-stripped |
| Diagnostics | `request_id`, `user_agent`, `referer`, `client_ip`, `client_ip_source`, `x_forwarded_for`, `upstream_cluster`, `upstream_host` | Client IP nullable; XFF retained; referer query-stripped |

Key semantics:

- **Durations** are milliseconds. Kong combined records are `NULL`, not zero.
- **`bytes_sent`** is the gateway's body-bytes-sent metric in both profiles. If
  Kong enrichment uses `$request_length` for `bytes_received`, it includes
  request line/headers and is not strictly comparable to Envoy body bytes;
  document and label the metric before comparing.
- **`service`** is populated from Envoy `backendCluster` for Kgateway; it is
  empty for current Kong combined logs. Normalize the cluster name in Vector if
  your dashboards need clean service names.
- **`route`** is empty unless `%ROUTE_NAME%` (Kgateway) or structured Kong
  metadata is present.
- **`client_ip_source`** records provenance: `remote_addr`, `xff_first`, or
  `unknown`. All records with `xff_first` need an explicit trust decision before
  being used for abuse controls.
- **`authority`** is not populated for Kong combined logs (Host is not a
  standard combined field) and is not a rollup dimension. It is stored as a
  plain string because it is untrusted/high-cardinality.
- **No dynamic JSON or map column.** Unknown fields require a deliberate schema
  version and migration.
- **No request/response bodies, cookies, auth headers, or query strings.**
  Referer query/fragment stripping is implemented in the reference Vector config.

### Nullable vs empty

Nullable is reserved for measurements/metadata that can genuinely be absent:

- `bytes_received`
- `duration_ms`
- `upstream_ms`
- `client_ip`

Strings that may be unavailable are empty strings (`route`, `service`,
`request_id`, `response_flags`, `response_code_details`, `authority`, etc.).
Do not replace missing latency with `0`. Do not use empty strings as a
substitute for "gateway does not support this signal" in dashboards; use the
coverage counters.

## 5. Storage tiers and physical layout

| Data | Engine | Partition | Default retention | Purpose |
|---|---|---|---|---|
| `http_events` detail | `ReplicatedReplacingMergeTree` | day | 30 days hot SSD, 90 days total (60 days S3 cold) | request investigation, path/client drilldown, coverage recovery |
| `http_rollup_1m` | `ReplicatedAggregatingMergeTree` | day | 45 days | alerts, short-window dashboards, coverage/freshness |
| `http_rollup_1h` | `ReplicatedAggregatingMergeTree` | month | 400 days | weekly/monthly trends, capacity, long-term history |
| `http_events_ingest_errors` | `ReplicatedMergeTree` | day | 30 days | ClickHouse parse errors + raw message; restricted access |
| `http_events_quarantine` | `ReplicatedMergeTree` | day | 30 days | Events with an unexpected `schema_version` |
| Kafka source topic | broker topic | - | 7-14 days (deployment choice) | buffer and replay |

The defaults mirror the idea of retaining detail for a bounded recent period
while keeping long-term pre-aggregates. See the review response for the
distinction between these defaults and compliance requirements.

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
  known service/time window; a route-only time query (without service) is not a
  primary-key prefix.
- `event_id` is present for best-effort ReplacingMergeTree deduplication.

**`gateway_name` is intentionally not in the detail sort key.** The architecture
review suggested adding it, but its own proposed key omitted it. Putting
`gateway_name` before `event_time` would break the service + time prefix for
queries that do not know the logical gateway; putting it after `event_time`
would not help filtering. The rollups include `gateway_name` as a dimension, and
detail queries can still filter on it as a non-key column. Revisit this if query
logs show that most detail access always scopes a gateway; changing the key
requires a new table/version, because `ORDER BY` is immutable.

**Route-only time queries are a deliberate limitation.** The current key
prioritizes service + time because that is the access path used by the cookbook
and the most common incident drilldown. A query that filters a route and a time
window but not its service scans more of the service partitions. The intended
workarounds are: include the known service in route detail queries, use the
rollups for route trends, or add a projection/versioned table if route-only
detail becomes a first-class requirement. The review records this trade-off
rather than claiming the key serves every access path.

**Existing tables do not migrate automatically.** `CREATE TABLE IF NOT EXISTS`
does not change an existing `ORDER BY`, column type, or TTL. The DDL targets a
fresh deployment; if an earlier table already exists, create a versioned table
or run an explicit migration. Do not assume rerunning the file applies the new
key or type.

`PARTITION BY toDate(event_time)` gives daily partitions. With 90 days of detail,
that is a bounded number of partitions; the 1h rollup uses monthly partitions so
400 days remains compact. All time expressions are UTC.

TTL:

```sql
TTL toDateTime(event_time) + INTERVAL 30 DAY TO VOLUME 'cold',
    toDateTime(event_time) + INTERVAL 90 DAY DELETE
```

Requires a `hot_cold` storage policy. If only local disks exist, remove the
move-to-volume rule and adjust retention.

### Rollup dimensions and states

Both rollups group by:

```text
(bucket, cluster, environment, gateway_type, namespace, gateway_name,
 service, route, method, status, response_flags)
```

They store:

- additive counts and byte sums (`requests`, `bytes_sent`, `bytes_received`,
  `bytes_received_requests`, latency/upstream counts);
- coverage counters (`route_present_requests`,
  `request_id_present_requests`, `client_ip_present_requests`);
- freshness maxima (`max_event_time`, `max_ingest_time`);
- latency/upstream sums and quantile states
  (`quantiles(0.5, 0.95, 0.99)`).

High-cardinality diagnostics (path, authority, user agent, referer, request ID,
client IP) are not rollup dimensions. Client/IP use cases need a separate
short-retention rollup if continuous top-talker monitoring is required; the
core rollups do not provide it.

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
  the same partition/shard, at merge time.
- Duplicates replayed to another shard are not removed globally.
- Rollup MVs count every insert. A duplicate event is counted twice even if the
  detail duplicate is later merged away. Rollups are not idempotent.
- Do not use rollups for billing or legal counts.

### Query routing

- Short/recent windows: start with `http_rollup_1m` (for example <=24-72 hours;
  tune from measured scan cost).
- Longer windows: `http_rollup_1h` up to 400 days.
- Ranges crossing the 1m retention boundary must use non-overlapping bounds; do
  not sum both tables over the same buckets.
- Detail: only with a bounded time range and selective deployment/service
  filters. Global time-only detail scans are deliberately not the primary path.
- Request lookup: include known `gateway_type`/`namespace`/`service` filters so
  `event_time` is the next key prefix, plus the `request_id` bloom filter. If a
  global request-ID lookup (without deployment/service context) is a
  first-class requirement, add a time-first projection or a dedicated lookup
  table after measuring query logs; do not rely on the bloom filter alone.

## 6. Common use cases and query patterns

| Question | Table / path | Notes |
|---|---|---|
| Are 5xx errors rising? | 1m rollup by deployment/gateway/service/route/status | use minimum request volume |
| Which routes are worst? | 1h rollup with error rate and latency quantiles | filter cluster/environment |
| Is this a timeout, no-healthy-upstream, or connect failure? | response flags/status in 1m rollup or detail | Kgateway only until Kong is enriched |
| Is latency gateway or upstream? | compare duration and upstream duration | Kgateway only until Kong is enriched |
| Which request failed? | detail by `request_id` with deployment/time filters | bounded window; bloom index |
| Which paths are failing? | detail by deployment + service + time, group by path | current key supports service + time |
| Top clients / abuse | detail with bounded filters, or a dedicated client rollup | core rollups exclude IP; Kong combined lacks service |
| Traffic/bandwidth trend | 1h rollup | long-term history |
| Coverage/freshness | 1m rollup using coverage counters and maxima | avoid detail time-only scans |

The executable queries are in [sql/02_queries.sql](../sql/02_queries.sql).
Query 8 in that cookbook was corrected after review: the earlier version
selected Kong records with a non-empty `service`, but Kong combined logs emit an
empty service, so it returned no rows for the intended source. The current
example uses Kgateway and documents the Kong limitation. A dedicated client
rollup remains an open design option.

## 7. Data quality, evolution, and open items

### Data quality signals

- **Coverage counters** in the 1m/1h rollups show percentages for duration,
  upstream duration, bytes received, route, request ID, and client IP.
- **Freshness maxima** (`max_event_time`, `max_ingest_time`) expose event-to-
  ingest lag; `max(bucket)` gives a bucket-start staleness view.
- **DLQ rate and reasons** expose parser/validation failures.
- **`schema_version`** is enforced by the ingest MV: only version 1 enters the
  detail/rollup path, and other versions are captured in
  `http_events_quarantine`. ClickHouse parse failures are captured in
  `http_events_ingest_errors` via Kafka stream error mode. The setup ordering of
  these MVs still needs staging validation.
- **Row counts / parts** detect ingestion gaps and small-insert problems.

### Schema evolution

- Add columns additively with defaults; never rename or repurpose an existing
  column.
- Changing an MV definition is a new versioned table/MV plus backfill, not an
  in-place edit of a deployed definition.
- Changing `ORDER BY` requires a new table/version; plan the key before
  production data exists. Remember that `CREATE TABLE IF NOT EXISTS` will not
  migrate an existing table.
- Planned fields for distinguishing source profiles: `log_format` and
  `parser_version`. These are not in v1.1 yet.
- A structured Kong profile and `log_format`/`parser_version` fields are the
  main schema evolutions to schedule next.

### Open data questions

1. What retention is required for raw/source logs versus aggregates? Compliance
   may require an object-storage archive rather than a longer ClickHouse TTL.
2. Is there a tenant or team dimension distinct from the gateway pod namespace?
   If yes, add a bounded dimension and row policies before onboarding shared
   gateways.
3. Is continuous client/IP analysis required? If yes, add a short-retention
   client rollup rather than scanning detail.
4. Should `gateway_name` become part of the detail key? The current decision is
   no; validate against real query logs.
5. Which Kong edition/version and logging mechanism can provide a structured
   profile? That determines when Kong parity is possible.
6. Do existing v1 tables need migration to the current key, types, and MVs?
   Versioned tables or an explicit migration plan are required; rerunning DDL
   with `IF NOT EXISTS` is not sufficient.

## Related documents

- [Architecture overview](01-architecture.md)
- [ClickHouse configuration](03-clickhouse-configuration.md)
- [Vector configuration](04-vector-configuration.md)
- [Review response](05-review-response.md)
- [ClickHouse schema](../sql/01_schema.sql)
- [Query cookbook](../sql/02_queries.sql)
