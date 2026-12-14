# Gateway API HTTP analytics

**Status:** architecture documentation; current artifacts are validated against ClickHouse 26.11.20.21 and Vector 0.63  
**Deployment:** Kgateway (Envoy) + Kong on Kubernetes; ClickHouse 3 nodes, 1 shard, 3 replicas, local disks only

This repository contains the design for a logging analytics pipeline:

```text
Gateway pods -> Vector DaemonSet -> Kafka -> ClickHouse Kafka Engine + MVs
                                      -> detail table + 1m/1h rollups
```

The core recommendations are:

- Normalize both gateway formats into **one canonical event contract** at Vector.
- Use Kafka as the buffer/replay window and ClickHouse Kafka Engine + MVs for ingestion.
- Keep full per-request **detail** for investigation and **pre-aggregated** 1m/1h rollups for long-term history.
- Do not treat Kong combined logs as equivalent to Envoy JSON logs: Kong lacks timings, route/service identity, request IDs, and upstream error detail until it is enriched.
- Run ClickHouse with 1 shard and 3 replicas on local disks. Each node stores the full data set.

## Documentation map

| Document | What it covers |
|---|---|
| [docs/01-architecture.md](docs/01-architecture.md) | High-level architecture, components, data flow, delivery/failure model, topology, security, and rollout |
| [docs/02-data-model.md](docs/02-data-model.md) | Unified vs gateway-separated data model, canonical event schema, detail/rollup layout, coverage, and open data questions |
| [docs/03-clickhouse-configuration.md](docs/03-clickhouse-configuration.md) | ClickHouse 26.11 prerequisites, Kafka Engine settings, MVs, TTL, compression, tuning, validation, and operations |
| [docs/04-vector-configuration.md](docs/04-vector-configuration.md) | Vector deployment, pod labels, parsing, validation/DLQ, sinks, configuration variables, and known gaps |

## Executable / reference artifacts

- [sql/01_schema.sql](sql/01_schema.sql) - ClickHouse DDL: Kafka table, ingest/error/quarantine MVs, detail table, rollups, distributed read tables.
- [sql/02_queries.sql](sql/02_queries.sql) - query cookbook for errors, latency, request lookup, coverage, freshness, and traffic drops.
- [vector/agent.yaml](vector/agent.yaml) - reference Vector agent configuration for both gateway formats.

## Current validation state

- `vector validate --no-environment --skip-healthchecks vector/agent.yaml` passes with Vector 0.63.
- The ClickHouse schema, materialized views (including schema-version quarantine and Kafka error capture), and all 12 query-cookbook queries were executed with ClickHouse 26.11.20.21 using synthetic data in a single-node adaptation of the 3-node topology.
- The single-node validation adaptation replaced replicated engines with local MergeTree engines and resolved `_all` reads to local tables; it did not exercise the three-node cluster or live Kafka.
- A live Kafka -> ClickHouse cluster, the 3-replica local-disk topology, and offset/commit-crash scenarios still need an integration test.
- Remaining open items include runtime validation of the Kafka stream-error and quarantine path (including MV setup ordering), migration/versioning of existing tables, route-only detail access, type/batch measurement, structured Kong logging, environment injection in Vector, trusted-proxy client-IP handling, and a structured client/IP rollup.

## Reading order

1. [Architecture](docs/01-architecture.md) for the system shape and operational constraints.
2. [Data model](docs/02-data-model.md) for the unified-vs-separated decision and schema.
3. [ClickHouse configuration](docs/03-clickhouse-configuration.md) and [Vector configuration](docs/04-vector-configuration.md) for deployment details.

## References

- [HTTP Analytics for 6M requests per second using ClickHouse](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/) - Cloudflare's request pipeline, schema/index-granularity lessons, and the detail-vs-aggregate split.
- [Log analytics using ClickHouse](https://blog.cloudflare.com/log-analytics-using-clickhouse/) - schema alternatives, compression, partitioning, skip indexes, and ABR tables.
- [Envoy access logging](https://www.envoyproxy.io/docs/envoy/latest/configuration/observability/access_log/usage) - access-log command operators.
- [Vector `kubernetes_logs` source](https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/) and [Kafka sink](https://vector.dev/docs/reference/configuration/sinks/kafka/) - agent configuration and delivery behavior.
- [ClickHouse Kafka Engine](https://clickhouse.com/docs/en/engines/table-engines/integrations/kafka) - consuming from Kafka with materialized views.
