# Architecture overview

This document describes the system structure and the design decisions that matter
before you read the schema or configuration details. The data contract and the
gateway normalization decision are in
[02-data-model.md](02-data-model.md). The implementation details are in
[03-clickhouse-configuration.md](03-clickhouse-configuration.md) and
[04-vector-configuration.md](04-vector-configuration.md).

## 1. Purpose and scope

The system builds HTTP analytics for Kgateway (Envoy-based) and Kong Gateway API
traffic that runs on Kubernetes. It uses the existing Vector -> Kafka -> ClickHouse
stack.

The system must:

- keep per-request detail for investigation.
- provide a compact long-term history for dashboards and capacity planning.
- report error rates, latency, upstream failures, traffic/bandwidth, coverage,
  and data freshness.
- support both gateway types without pretending that their logs expose the same
  fields.
- remain cheap to store and predictable to operate.

The system is not a full-text log search system, an application log platform, or a
billing/audit ledger. Those are different products with different consistency
and retention requirements.

Assumptions:

- Every Kubernetes cluster runs a Vector DaemonSet that can read pod logs.
- Kafka is reachable from both Vector and ClickHouse.
- ClickHouse 26.11.20.21 runs 3 nodes with 1 shard and 3 replicas. Keeper
  provides a quorum for replication. Each node uses local disks for its full
  replica.
- Gateway pods can be labeled and their access-log configuration can be changed.

## 2. The source reality

The two gateway logs are not equivalent. With the currently supplied formats:

- **Kong combined logs** have basic access fields (peer address, request line,
  status, body bytes sent, referer, user agent). They have no total/upstream
  latency, route/service identity, request ID, request bytes, or upstream error
  detail. X-Forwarded-For may or may not be present.
- **Kgateway JSON logs** have timings, response flags, bytes received/sent,
  request ID, backend cluster/host, and XFF. The supplied format lacks a
  downstream peer address and route name. You can add those fields with Envoy
  access log operators.

Kong's missing fields cannot be recovered later. The architecture therefore
treats Kong combined logs as a **degraded source**. It makes missing values
explicit (`NULL` or empty). It also uses coverage counters so dashboards can
distinguish "fast" from "not measured". Structured Kong logging is the parity
path. The full comparison and field mapping are in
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

  V -->|"valid canonical events\nJSON, zstd"| T["Kafka topic per environment\ngateway.http.events.prod.v1"]
  V -->|"parser failures + raw line"| DLQ["Kafka DLQ topic"]

  subgraph CH["ClickHouse 3 nodes · 1 shard · 3 replicas · local disks"]
    KT["Kafka Engine table\n(local on every node)"]
    MV1["ingest MV"]
    D["http_events\ndetail"]
    MV2["1m rollup MV"]
    MV3["1h rollup MV"]
    R1["http_rollup_1m"]
    R2["http_rollup_1h"]
    READ["Distributed read tables"]
    KT --> MV1 --> D
    D --> MV2 --> R1
    D --> MV3 --> R2
    D --> READ
    R1 --> READ
    R2 --> READ
  end

  T --> KT
  READ --> API["Grafana / analytics API / drilldown"]
```

This is a logging analytics design. Logs from both gateways flow through the
same pipeline into ClickHouse, where detail and pre-aggregated rollups serve
investigation, dashboards, and alerting.

## 4. Components and responsibilities

| Component | Owns | Does not own |
|---|---|---|
| Kong / Kgateway data planes | Emitting access logs with the configured format | Parsing, enrichment, retention |
| Vector DaemonSet | Reading pod logs, adding Kubernetes metadata, selecting the parser profile, normalization, validation, DLQ routing, Kafka delivery | Long-term storage, cross-gateway aggregation |
| Kafka | Durable buffer, replay window, ordering/partitioning, separating valid events from the DLQ | Query semantics, aggregation |
| ClickHouse Kafka Engine | Consuming Kafka with a shared consumer group and inserting batches | Application-level validation of every field |
| ClickHouse ingest MV | Mapping canonical Kafka records to the typed detail row and setting `ingest_time` | Cross-gateway parsing |
| ClickHouse detail table | Per-request investigation and exact-ish short-window recovery | Dashboard-scale scans |
| Rollup MVs/tables | Incremental 1m/1h aggregation, coverage counters, freshness maxima | Recovery of missing source fields |
| Error/quarantine MVs/tables | Capture ClickHouse parse failures and unexpected schema versions away from analytics tables | Serving queries or replacing source validation |
| Distributed read tables | Read access to the local replicated tables | Storage |
| Grafana / API / alerting | Query routing, visualization, operational alerts | Ingestion or parsing |

### Design rules

1. **Normalize once, at Vector.** Gateway-specific parsing stays out of Kafka
   and ClickHouse. Kafka and ClickHouse see one schema, one set of labels, and
   one set of units.
2. **Kafka is not an archive.** It is a buffer and a short replay window. If the
   business requires immutable raw logs for compliance, manage that archive
   separately. Do not use Kafka retention as the archive.
3. **Detail is for humans and incidents.** Dashboards query rollups. A detail
   query must be time-bounded and should include deployment/service dimensions.
4. **Aggregates are not sampled.** Every ingested event contributes to the
   rollups. The query layer selects 1m or 1h resolution based on time range.
5. **Missing means missing.** Kong latency is `NULL`, not `0`. Coverage counters
   expose the difference.
6. **Make deployment identity explicit.** `cluster`, `environment`, and
   `gateway_name` are dimensions, not hidden assumptions.

## 5. Why these choices?

### Why not parse in ClickHouse?

The Kgateway and Kong formats differ enough that ClickHouse-side parsing would
either create two schemas or require awkward parsing/unions. Vector already has
the Kubernetes metadata (namespace, pod, labels) that the log line does not
contain. Vector can also validate bad records and route them to a DLQ before
they become poison messages in a Kafka partition. Keeping ClickHouse MVs simple
and typed also preserves compression and query predictability.

A per-gateway topic plus ClickHouse-side parsing is a valid alternative if
schema evolution is better handled by the database team. It makes every
downstream query gateway-aware and moves parsing risk into shared ingestion. For
these reasons, it is not the default here.

### Why the ClickHouse Kafka Engine + MV?

It removes a custom consumer service and uses ClickHouse's native batch
ingestion. The cost is at-least-once delivery and limited control over
deduplication. See the delivery section.

### Why keep detail and aggregates?

Storing full detail for a year at high volume is expensive, but rollups cannot
answer "which request failed?" or "which path is spiking?" at 45/400 days of
detail granularity. The detail + pre-aggregate model keeps:

- detail for a bounded recent window.
- 1m rollups for alerts and short windows.
- 1h rollups for long-term history.

This design follows Cloudflare's separation of request logs from pre-aggregated
analytics, but the rollups here are **not sampled**. The system implements the
"adaptive resolution" idea by choosing among tables, not by dropping a
percentage of events.

### Why a unified data model?

Cross-gateway queries and shared rollups are much simpler with one canonical
schema. The trade-off is that fields missing from one gateway must be nullable
or empty and must be labeled as such. A fully split model preserves gateway
semantics but makes comparisons, dashboard queries, and schema evolution
duplicated. See
[02-data-model.md](02-data-model.md#2-unified-vs-gateway-separated-data) for the
decision, alternatives, and hybrid option.

## 6. Delivery and failure model

### Delivery semantics

The pipeline is **at-least-once**:

- Vector can retry a Kafka batch.
- The ClickHouse Kafka Engine commits offsets after its insert. A crash between
  insert and offset commit can replay a batch.
- Kafka captures buffer/replay. It does not make ingestion exactly-once.
- `ReplacingMergeTree` can collapse duplicate detail rows only during merges,
  and only within the same partition on the single shard.
- Rollup MVs fire on inserts. They count a duplicate event twice even if the
  detail duplicate is later removed. Rollups are not idempotent.

Vector generates the event ID, so Kafka/ClickHouse retries preserve it. A fresh
Vector read of the same log line after checkpoint loss produces a new ID. If
you require stronger deduplication, derive a deterministic `event_id` from
`(gateway_type, cluster, request_id)` for gateways that guarantee a unique
request ID. Add a dedup stage before aggregation if you need stronger guarantees.

Consequences:

- Treat rollup counts as operational indicators, not billing/audit counts.
- Use bounded `FINAL` detail queries only on small windows when exact rows
  matter. Never schedule `OPTIMIZE TABLE ... FINAL`.
- You must backfill rollups from deduplicated detail (or a bounded `FINAL`
  selection) when replay duplicates are plausible.

### Failure modes

| Failure | Effect | Mitigation |
|---|---|---|
| Vector down | Node logs rotate. Events not yet delivered may be lost | DaemonSet restart, disk buffer, node alerts, Vector logs |
| Vector source checkpoint loss | A re-read creates new event IDs. Duplicates or gaps are possible | Monitor checkpoints. Use deterministic IDs where possible. Use an independent archive if required |
| Kafka down/slow | Vector disk buffer fills and applies backpressure | Kafka retention/health, buffer alerts |
| ClickHouse down | Kafka lag grows | Alert on consumer lag. Keep Kafka retention longer than planned downtime |
| Malformed record in ClickHouse | With the configured stream error mode, ClickHouse captures the record in the error table instead of blocking a partition. Setup ordering still needs staging validation | Vector validation + DLQ. ClickHouse error table/MV. Monitor error capture and consumer lag |
| Unexpected `schema_version` | A future producer can change semantics of existing columns | The main MV accepts only version 1. Other versions go to quarantine (validate setup ordering and alerts) |
| Rollup target failure | Chained rollup insert can fail the detail insert | Monitor coupling. Decide the MV error policy and the rebuild/backfill procedure (open) |
| Schema drift | Wrong or missing values in typed columns | Schema versions, parser tests, Vector -> ClickHouse contract test, coverage dashboard |
| Consumer-group reset / rebalance | Replayed duplicates are counted twice by rollups; detail dedup happens only at merge | Accept at-least-once or add a dedup layer |

### Schema and poison-record guardrails

The Kafka Engine now runs with `kafka_handle_error_mode = "stream"`. The main
ingest MV accepts only rows that parsed without error and have
`schema_version = 1`. Other schema versions go to `http_events_quarantine`. Parse
failures go to `http_events_ingest_errors` with the original message and error
text. Kafka consumption starts when the first MV attaches. On ClickHouse
26.11.20.21, use Kafka-table `SYSTEM STOP` while creating the ingest MVs, then
`SYSTEM START` after all three MVs exist. Validate this setup order in staging
and monitor both side tables.

### Acknowledgment limits

Vector's `kubernetes_logs` source does not support end-to-end acknowledgements
in the tested version. A sink-side disk buffer and Kafka retries protect
delivery after Vector accepted an event. However, they do not eliminate the
source-side crash window. This is acceptable for operational analytics. A
billing or compliance pipeline needs a source with acknowledgements or an
independent authoritative archive.

## 7. Topology and capacity

The target production topology is:

- Kafka: 3 brokers, topic replication factor 3, `min.insync.replicas=2`,
  per-environment topics.
- Vector: one DaemonSet per Kubernetes cluster, with a hostPath for checkpoints
  and disk buffering.
- ClickHouse 26.11.20.21: 3 nodes, 1 shard, 3 replicas, local disks only. Each
  node stores the full data set. Keeper provides a quorum of 3.
- Kafka consumer group: all ClickHouse nodes in one environment's cluster share
  the group, so the group consumes each Kafka partition once.
- Query layer: read-only users/Grafana query the `*_all` Distributed tables or
  any replica.

Capacity notes:

- **Kafka partitions** cap ClickHouse Kafka Engine parallelism. Add partitions
  before you add consumers. You cannot reduce partitions later.
- With one shard and three replicas, every node stores the full 90-day detail
  set plus the 1m/1h rollups. Size each node's local disks for that data, merge
  headroom, and growth. Detail retention is bounded by local disk capacity.
- Measure the actual compressed bytes per event, rollup state size, and parts
  per hour before choosing retention or node hardware.

The ClickHouse configuration document covers consumer counts, block sizes, index
granularity, and capacity math.

## 8. Pipeline health and alerting

Monitor the logging pipeline with health checks and log-derived queries:

- Kafka: consumer-group lag and topic health.
- ClickHouse: `system.kafka_consumers` errors, `system.parts` growth/active
  parts, delayed inserts, merge activity, and import throughput.
- DLQ volume and reasons.
- Freshness: latest rollup bucket plus the event-to-ingest lag exposed by the
  rollup's `max_event_time` / `max_ingest_time`.

Build alerts from the log-derived rollups, coverage/freshness checks, DLQ
signals, and the pipeline checks above.

## 9. Security and privacy

- Do not ingest request/response bodies, cookies, Authorization headers, or
  query strings. The reference Vector configuration strips query/fragment data
  from paths and referers.
- Treat X-Forwarded-For as untrusted unless you define a trusted-proxy
  algorithm. Behind an L4 load balancer, the immediate peer may be the
  balancer. An XFF fallback is not authoritative for abuse blocking.
- Protect Kafka with TLS/SASL and ACLs, ClickHouse with TLS/authentication and
  least-privilege users, and the local disks with disk encryption and OS access
  controls. Keep credentials in Kubernetes secrets.
- The DLQ contains raw access-log lines and needs short retention and restricted
  ACLs.
- User agents, referers, and IP addresses may be personal data. Apply retention,
  access control, and (if required) hashing or column-level TTL.

## 10. Rollout

1. **Fix the source contract.** Add pod labels, the recommended Kgateway
   operators, and structured Kong logging for parity. Define trusted-proxy
   handling.
2. **Provision the backend.** Provision Kafka topics, offset retention, the
   ClickHouse Keeper quorum, local-disk DDL, and query routing.
3. **Shadow one namespace.** Parse a subset. Validate coverage and volume
   against expected access-log volume. Inspect the DLQ.
4. **Load-test.** Measure compressed bytes/event, rollup size, parts created per
   hour, insert latency, and query latency. Tune batch/consumer settings and
   routing thresholds from measurements.
5. **Build dashboards and alerts.** Use the log-derived detail and rollups for
   dashboards, investigation, and alerting.
6. **Expand and revisit.** Add tenants, a client rollup, or an archive only when
   a concrete use case justifies the cost.

## 11. Decisions and open questions

The table below summarizes the main architectural choices. The linked documents
give the details.

| Decision | Choice | Main alternative |
|---|---|---|
| Parsing location | Vector, one canonical schema | Per-gateway topics + ClickHouse parsing |
| Ingestion | Kafka Engine + MV | Custom Kafka consumer |
| Schema | Fixed typed columns | Dynamic JSON/map |
| History | Pre-aggregated 1m/1h rollups | Sampled/ABR tables |
| Gateway modeling | Unified core contract | Fully split per gateway, or unified core + separate raw/extension path |
| Deduplication | Best-effort within shard/partition | Stateful exactly-once stream processor |

Open items include runtime validation of the error/quarantine path, migration of
existing tables, route-only detail access, measurement of cardinality/retention
and insert sizes, structured Kong logging, environment injection, trusted-proxy
handling, and tenant/client-rollup design.

## Related documents

- [Data model and gateway normalization](02-data-model.md)
- [ClickHouse configuration](03-clickhouse-configuration.md)
- [Vector configuration](04-vector-configuration.md)

## References

- [HTTP Analytics for 6M requests per second using ClickHouse](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/)
- [Log analytics using ClickHouse](https://blog.cloudflare.com/log-analytics-using-clickhouse/)
- [Envoy access logging](https://www.envoyproxy.io/docs/envoy/latest/configuration/observability/access_log/usage)
- [Vector `kubernetes_logs` source](https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/)
- [ClickHouse Kafka Engine](https://clickhouse.com/docs/en/engines/table-engines/integrations/kafka)
