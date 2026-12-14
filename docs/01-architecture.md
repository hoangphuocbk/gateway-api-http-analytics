# Architecture overview

This document describes the system shape and the design decisions that matter
before reading the schema or configuration details. The data contract and the
gateway normalization decision are in
[02-data-model.md](02-data-model.md); the implementation details are in
[03-clickhouse-configuration.md](03-clickhouse-configuration.md) and
[04-vector-configuration.md](04-vector-configuration.md).

## 1. Purpose and scope

Build HTTP analytics for Kgateway (Envoy-based) and Kong Gateway API traffic
running on Kubernetes, using the existing Vector -> Kafka -> ClickHouse stack.

The system must:

- keep per-request detail for investigation;
- provide a compact long-term history for dashboards and capacity planning;
- report error rates, latency, upstream failures, traffic/bandwidth, coverage,
  and data freshness;
- support both gateway types without pretending that their logs expose the same
  fields;
- remain cheap to store and predictable to operate.

It is not a full-text log search system, an application log platform, or a
billing/audit ledger. Those are different products with different consistency
and retention requirements.

Assumptions:

- Every Kubernetes cluster runs a Vector DaemonSet that can read pod logs.
- Kafka is reachable from both Vector and ClickHouse.
- ClickHouse has Keeper/ZooKeeper and, for the default retention tier, an
  S3-compatible cold disk.
- Gateway pods can be labeled and their access-log configuration can be changed.

## 2. The source reality

The two gateway logs are not equivalent. With the currently supplied formats:

- **Kong combined logs** have basic access fields (peer address, request line,
  status, body bytes sent, referer, user agent) but no total/upstream latency,
  route/service identity, request ID, request bytes, or upstream error detail.
  X-Forwarded-For may or may not be present.
- **Kgateway JSON logs** have timings, response flags, bytes received/sent,
  request ID, backend cluster/host, and XFF, but the supplied format lacks a
  downstream peer address and route name. Those can be added with Envoy access
  log operators.

Kong's missing fields cannot be recovered later. The architecture therefore
treats Kong combined logs as a **degraded source** and makes missing values
explicit (`NULL` or empty), with coverage counters so dashboards can distinguish
"fast" from "not measured". Structured Kong logging is the parity path. The
full comparison and field mapping are in
[02-data-model.md](02-data-model.md#3-source-coverage-and-gateway-mapping).

## 3. System context

```mermaid
flowchart LR
  subgraph K8S["Kubernetes node"]
    K["Kong data plane\n(access logs)"]
    G["Kgateway data plane\n(Envoy access logs)"]
    LOGS[("/var/log/pods")]
    V["Vector DaemonSet\nlabel, parse, normalize, validate"]
    K --> LOGS
    G --> LOGS
    LOGS --> V
  end

  subgraph OBS["SLO / metrics path"]
    P["Prometheus / gateway metrics"]
    AL["SLO alerting"]
    P --> AL
  end

  K -.->|metrics| P
  G -.->|metrics| P

  V -->|"valid canonical events\nJSON, zstd"| T["Kafka topic per environment\ngateway.http.events.prod.v1"]
  V -->|"parser failures + raw line"| DLQ["Kafka DLQ topic"]

  subgraph CH["ClickHouse cluster"]
    KT["Kafka Engine table\n(local on every node)"]
    MV1["ingest MV"]
    D["http_events\ndetail"]
    MV2["1m rollup MV"]
    MV3["1h rollup MV"]
    R1["http_rollup_1m"]
    R2["http_rollup_1h"]
    COLD[("S3 cold volume")]
    READ["Distributed read tables"]
    KT --> MV1 --> D
    D --> MV2 --> R1
    D --> MV3 --> R2
    D -->|"TTL"| COLD
    D --> READ
    R1 --> READ
    R2 --> READ
  end

  T --> KT
  READ --> API["Grafana / analytics API / drilldown"]
  READ --> DASH["Historical dashboards"]
```

The diagram shows two complementary observability paths:

- **Logs -> ClickHouse** for cross-gateway analytics, high-cardinality
  investigation, and history.
- **Gateway metrics -> Prometheus** for low-latency SLO paging where available.
  This matters most for Kong, whose combined logs lack latency, and for any
  source that can lose lines during agent crashes or log rotation.

## 4. Components and responsibilities

| Component | Owns | Does not own |
|---|---|---|
| Kong / Kgateway data planes | Emitting access logs and metrics with the configured format | Parsing, enrichment, retention |
| Vector DaemonSet | Reading pod logs, adding Kubernetes metadata, selecting the parser profile, normalization, validation, DLQ routing, Kafka delivery | Long-term storage, cross-gateway aggregation, SLO calculation |
| Kafka | Durable buffer, replay window, ordering/partitioning, separating valid events from the DLQ | Query semantics, aggregation |
| ClickHouse Kafka Engine | Consuming Kafka with a shared consumer group and inserting batches | Application-level validation of every field |
| ClickHouse ingest MV | Mapping canonical Kafka records to the typed detail row and setting `ingest_time` | Cross-gateway parsing |
| ClickHouse detail table | Per-request investigation and exact-ish short-window recovery | Dashboard-scale scans |
| Rollup MVs/tables | Incremental 1m/1h aggregation, coverage counters, freshness maxima | Recovery of missing source fields |
| Error/quarantine MVs/tables | Capture ClickHouse parse failures and unexpected schema versions away from analytics tables | Serving queries or replacing source validation |
| S3 cold volume | Retention extension for detail | Serving live ingestion |
| Distributed read tables | Query fan-out across shards | Storage |
| Grafana / API / alerting | Query routing, visualization, operational alerts | Ingestion or parsing |

### Design rules

1. **Normalize once, at Vector.** Gateway-specific parsing stays out of Kafka
   and ClickHouse. Kafka and ClickHouse see one schema, one set of labels, and
   one set of units.
2. **Kafka is not an archive.** It is a buffer and a short replay window. If the
   business requires immutable raw logs for compliance, add an object-storage
   archive with its own lifecycle rather than extending Kafka retention.
3. **Detail is for humans and incidents.** Dashboards query rollups. A detail
   query must be time-bounded and should include deployment/service dimensions.
4. **Aggregates are not sampled.** Every ingested event contributes to the
   rollups. The query layer selects 1m or 1h resolution based on time range.
5. **Missing means missing.** Kong latency is `NULL`, not `0`; coverage counters
   expose the difference.
6. **Make deployment identity explicit.** `cluster`, `environment`, and
   `gateway_name` are dimensions, not hidden assumptions.

## 5. Why these choices?

### Why not parse in ClickHouse?

The Kgateway and Kong formats differ enough that ClickHouse-side parsing would
either create two schemas or require awkward parsing/unions. Vector already has
the Kubernetes metadata (namespace, pod, labels) that the log line does not
contain, and it can validate and route bad records to a DLQ before they become
poison messages in a Kafka partition. Keeping ClickHouse MVs simple and typed
also preserves compression and query predictability.

A per-gateway topic plus ClickHouse-side parsing is a valid alternative if
schema evolution is better handled by the database team. It makes every
downstream query gateway-aware and moves parsing risk into shared ingestion, so
it is not the default here.

### Why the ClickHouse Kafka Engine + MV?

It removes a custom consumer service and uses ClickHouse's native batch
ingestion. The cost is at-least-once delivery and limited control over
deduplication; see the delivery section.

### Why keep detail and aggregates?

Storing full detail for a year at high volume is expensive, but rollups cannot
answer "which request failed?" or "which path is spiking?" at 45/400 days of
detail granularity. The two-tier model keeps:

- detail for a bounded recent window;
- 1m rollups for alerts and short windows;
- 1h rollups for long-term history.

This is inspired by Cloudflare's separation of request logs from pre-aggregated
analytics, but the rollups here are **not sampled**. The "adaptive resolution"
idea is implemented by choosing among tables, not by dropping a percentage of
events.

### Why a unified data model?

Cross-gateway queries and shared rollups are much simpler with one canonical
schema. The trade-off is that fields missing from one gateway must be nullable
or empty and must be labeled as such. A fully split model preserves gateway
semantics but makes comparisons, dashboard queries, and schema evolution
duplicated. The decision, alternatives, and hybrid option are documented in
[02-data-model.md](02-data-model.md#2-unified-vs-gateway-separated-data).

## 6. Delivery and failure model

### Delivery semantics

The pipeline is **at-least-once**:

- Vector can retry a Kafka batch.
- The ClickHouse Kafka Engine commits offsets after its insert; a crash between
  insert and offset commit can replay a batch.
- Kafka captures buffer/replay; it does not make ingestion exactly-once.
- Duplicate detail rows can be collapsed by `ReplacingMergeTree` only during
  merges, and only within the **same partition/shard**.
- Rollup MVs fire on inserts. A duplicate event is counted twice even if the
  detail duplicate is later removed. Rollups are not idempotent.

The event ID is generated by Vector, so Kafka/ClickHouse retries preserve it.
A fresh Vector read of the same log line after checkpoint loss produces a new
ID. If stronger deduplication is required, derive a deterministic `event_id`
from `(gateway_type, cluster, request_id)` for gateways that guarantee a unique
request ID, and route by a stable shard key or add a dedup stage before
aggregation.

Consequences:

- Treat rollup counts as operational metrics, not billing/audit counts.
- Use bounded `FINAL` detail queries only on small windows when exact rows
  matter; never schedule `OPTIMIZE TABLE ... FINAL`.
- Rollups must be backfilled from deduplicated detail (or a bounded `FINAL`
  selection) when replay duplicates are plausible.

### Failure modes

| Failure | Effect | Mitigation |
|---|---|---|
| Vector down | Node logs rotate; events not yet delivered may be lost | DaemonSet restart, disk buffer, node alerts, Vector metrics |
| Vector source checkpoint loss | Re-read creates new event IDs; possible duplicates/gaps | Monitor checkpoints; deterministic IDs where possible; independent archive if required |
| Kafka down/slow | Vector disk buffer fills and applies backpressure | Kafka retention/health, buffer alerts |
| ClickHouse down | Kafka lag grows | Alert on consumer lag; keep Kafka retention longer than planned downtime |
| Malformed record in ClickHouse | With the configured stream error mode it is captured in the error table instead of blocking a partition; setup ordering still needs staging validation | Vector validation + DLQ; ClickHouse error table/MV; monitor error capture and consumer lag |
| Unexpected `schema_version` | A future producer can change semantics of existing columns | Main MV accepts only version 1; other versions are quarantined (verify setup ordering and alerts) |
| Rollup target failure | Chained rollup insert can fail the detail insert | Monitor coupling; decide MV error policy and rebuild/backfill procedure (open) |
| Schema drift | Wrong or missing values in typed columns | Schema versions, parser tests, Vector -> ClickHouse contract test, coverage dashboard |
| Consumer-group reset / rebalance | Duplicates on another shard are not deduplicated | Stable problem; accept at-least-once or add dedup layer |
| Cold S3 latency | Slow ad-hoc queries; higher cost | Dashboards use rollups; set retention intentionally |

### Schema and poison-record guardrails

The Kafka Engine now runs with `kafka_handle_error_mode = "stream"`. The main
ingest MV accepts only rows that parsed without error and have
`schema_version = 1`; other schema versions go to
`http_events_quarantine`. Parse failures go to `http_events_ingest_errors` with
the original message and error text. Kafka consumption starts when the first MV
is attached, so the main MV is created first to protect valid data; early
error/quarantine records can be missed during setup unless Kafka-table
stop/start is available. Validate this ordering in staging and monitor both
side tables.

### Acknowledgment limits

Vector's `kubernetes_logs` source does not support end-to-end acknowledgements
in the tested version. A sink-side disk buffer and Kafka retries protect
delivery after Vector has accepted an event, but they do not eliminate the
source-side crash window. This is acceptable for operational analytics; a
billing or compliance pipeline needs a source with acknowledgements or an
independent authoritative archive.

## 7. Topology and scaling

A starting production topology is:

- Kafka: 3 brokers, topic replication factor 3, `min.insync.replicas=2`,
  per-environment topics.
- Vector: one DaemonSet per Kubernetes cluster, with a hostPath for checkpoints
  and disk buffering.
- ClickHouse: one shard with at least 2 replicas for availability initially;
  Keeper quorum of 3; a `hot_cold` storage policy.
- Kafka consumer group: shared by all ClickHouse nodes of one environment's
  cluster so a Kafka partition is consumed once per group.
- Query layer: read-only users/Grafana query the `*_all` Distributed tables.

Scaling levers:

- **Kafka partitions** cap ClickHouse Kafka Engine parallelism. Add partitions
  before adding consumers; partitions cannot be reduced later.
- **Shards** add write/CPU/local-disk capacity. With multiple shards, the Kafka
  table on every node shares one consumer group and rows land in one shard,
  replicated within it; queries aggregate through the Distributed tables.
- **Replicas** add read capacity and availability.
- **Retention/TTL** and compression tuning are cost levers; measure the actual
  compressed bytes per event and rollup state size before choosing them.

The ClickHouse configuration document covers consumer counts, block sizes, index
granularity, and capacity math.

## 8. Observability and alerting

Monitor the pipeline independently from the product alerts:

- Vector internal metrics: received/dropped/error events, Kafka send failures,
  disk-buffer utilization.
- Kafka: consumer-group lag and topic health.
- ClickHouse: `system.kafka_consumers` errors, `system.parts` growth/active
  parts, delayed inserts, merge activity, and import throughput.
- DLQ volume and reasons.
- Freshness: latest rollup bucket plus the event-to-ingest lag exposed by the
  rollup's `max_event_time` / `max_ingest_time`.

For SLO paging, prefer gateway Prometheus metrics where they exist. Use the
ClickHouse path for cross-gateway analytics, historical trends, and drilldown.
Reconcile rollup counts against gateway metrics periodically and define an
acceptable discrepancy.

## 9. Security and privacy

- Do not ingest request/response bodies, cookies, Authorization headers, or
  query strings. Paths and referers are stripped of query/fragment data in the
  reference Vector configuration.
- Treat X-Forwarded-For as untrusted unless a trusted-proxy algorithm is
  defined. Behind an L4 load balancer even the immediate peer may be the
  balancer; an XFF fallback is not authoritative for abuse blocking.
- Protect Kafka with TLS/SASL and ACLs, ClickHouse with TLS/authentication and
  least-privilege users, and S3 with bucket policies. Keep credentials in
  Kubernetes secrets.
- The DLQ contains raw access-log lines and needs short retention and restricted
  ACLs.
- User agents, referers, and IP addresses may be personal data. Apply retention,
  access control, and (if required) hashing or column-level TTL.

## 10. Rollout

1. **Fix the source contract.** Add pod labels, the recommended Kgateway
   operators, and structured Kong logging for parity. Define trusted-proxy
   handling.
2. **Provision the backend.** Kafka topics, offset retention, ClickHouse
   Keeper/storage policy, DDL, and query routing.
3. **Shadow one namespace.** Parse a subset, validate coverage and volume
   against gateway metrics, and inspect the DLQ.
4. **Load-test.** Measure compressed bytes/event, rollup size, parts created per
   hour, insert latency, and query latency. Tune batch/consumer settings and
   routing thresholds from measurements.
5. **Build dashboards and alerts.** Use rollups for product dashboards and
   gateway metrics for SLO paging where available.
6. **Expand and revisit.** Add tenants, a client rollup, or an archive only when
   a concrete use case justifies the cost.

## 11. Decisions and open questions

The main architectural choices are summarized in the table below; details live
in the linked documents.

| Decision | Choice | Main alternative |
|---|---|---|
| Parsing location | Vector, one canonical schema | Per-gateway topics + ClickHouse parsing |
| Ingestion | Kafka Engine + MV | Custom Kafka consumer |
| Schema | Fixed typed columns | Dynamic JSON/map |
| History | Pre-aggregated 1m/1h rollups | Sampled/ABR tables |
| Gateway modeling | Unified core contract | Fully split per gateway, or unified core + separate raw/extension path |
| Deduplication | Best-effort within shard/partition | Stateful exactly-once stream processor |
| SLO paging | Gateway metrics where available; ClickHouse for analytics | Log pipeline only |

Open questions and review findings are tracked in
[05-review-response.md](05-review-response.md), including runtime validation of
the error/quarantine path, migration of existing tables, route-only detail
access, structured Kong logging, environment injection, trusted-proxy handling,
and tenant/client-rollup design.

## Related documents

- [Data model and gateway normalization](02-data-model.md)
- [ClickHouse configuration](03-clickhouse-configuration.md)
- [Vector configuration](04-vector-configuration.md)
- [Review response](05-review-response.md)

## References

- [HTTP Analytics for 6M requests per second using ClickHouse](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/)
- [Log analytics using ClickHouse](https://blog.cloudflare.com/log-analytics-using-clickhouse/)
- [Envoy access logging](https://www.envoyproxy.io/docs/envoy/latest/configuration/observability/access_log/usage)
- [Vector `kubernetes_logs` source](https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/)
- [ClickHouse Kafka Engine](https://clickhouse.com/docs/en/engines/table-engines/integrations/kafka)
