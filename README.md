# Gateway API HTTP analytics

**Status:** reviewed architecture docs; current artifacts include the second-pass review fixes  
**Stack:** Kgateway (Envoy) + Kong on Kubernetes -> Vector Agent -> Kafka -> ClickHouse Kafka Engine + materialized views

This repository now contains a small documentation set instead of one long design
document. The architecture is still:

```text
Gateway pods -> Vector DaemonSet -> Kafka -> ClickHouse Kafka Engine + MVs
                                      -> detail table + 1m/1h rollups
```

The core recommendations are:

- Normalize both gateway formats into **one canonical event contract** at Vector.
- Use Kafka as the buffer/replay window and ClickHouse Kafka Engine + MVs for ingestion.
- Keep full per-request **detail** for investigation and **pre-aggregated** 1m/1h rollups for dashboards and history.
- Do not treat Kong combined logs as equivalent to Envoy JSON logs: Kong lacks timings, route/service identity, request IDs, and upstream error detail until it is enriched.

## Documentation map

| Document | What it covers |
|---|---|
| [docs/01-architecture.md](docs/01-architecture.md) | High-level architecture, components, data flow, delivery/failure model, scaling, security, and rollout |
| [docs/02-data-model.md](docs/02-data-model.md) | Unified vs gateway-separated data model, canonical event schema, detail/rollup layout, coverage, and open data questions |
| [docs/03-clickhouse-configuration.md](docs/03-clickhouse-configuration.md) | ClickHouse prerequisites, Kafka Engine settings, MVs, TTL, compression, tuning, validation, and operations |
| [docs/04-vector-configuration.md](docs/04-vector-configuration.md) | Vector deployment, pod labels, parsing, validation/DLQ, sinks, configuration variables, and known gaps |
| [docs/05-review-response.md](docs/05-review-response.md) | Review responses, second-pass findings, corrections, validation evidence, and prioritized remaining work |
| [docs/clickhouse-architecture-review.md](docs/clickhouse-architecture-review.md) | Original architecture review (kept unchanged) |

## Executable / reference artifacts

- [sql/01_schema.sql](sql/01_schema.sql) - ClickHouse DDL: Kafka table, ingest/error/quarantine MVs, detail table, rollups, distributed read tables.
- [sql/02_queries.sql](sql/02_queries.sql) - query cookbook for errors, latency, request lookup, coverage, freshness, and traffic drops.
- [vector/agent.yaml](vector/agent.yaml) - reference Vector agent configuration for both gateway formats.

## Current validation state

The current artifacts have been revalidated after the review fixes:

- `vector validate --no-environment --skip-healthchecks vector/agent.yaml` passes with Vector 0.63.
- The ClickHouse schema, materialized views (including schema-version quarantine and Kafka error capture), and query cookbook were executed against ClickHouse 25.8 using synthetic data in a single-node adaptation; all 12 cookbook queries ran.
- The second review pass removed the unused `client_ip` bloom index, scoped request-ID lookup to primary-key prefix filters, made the query 7 p95 null-safe, grouped query 12 by deployment, and documented migration risk for existing tables.
- A live Kafka -> ClickHouse cluster, S3 cold volume, replication, and offset/commit-crash scenarios still need an integration test.
- Remaining open items include runtime validation of the Kafka stream-error and quarantine path (including setup ordering), migration/versioning of existing tables, route-only detail access, type/batch measurement, structured Kong logging, environment injection in Vector, trusted-proxy client-IP handling, and a structured client/IP rollup.

See the review response for what was fixed now and what remains open.

## Reading order

1. [Architecture](docs/01-architecture.md) for the system shape and operational constraints.
2. [Data model](docs/02-data-model.md) for the unified-vs-separated decision and schema.
3. [ClickHouse configuration](docs/03-clickhouse-configuration.md) and [Vector configuration](docs/04-vector-configuration.md) for deployment details.
4. [Review response](docs/05-review-response.md) for the audit trail and next steps.

## References

- [HTTP Analytics for 6M requests per second using ClickHouse](https://blog.cloudflare.com/http-analytics-for-6m-requests-per-second-using-clickhouse/) - Cloudflare's request pipeline, schema/index-granularity lessons, and the detail-vs-aggregate split.
- [Log analytics using ClickHouse](https://blog.cloudflare.com/log-analytics-using-clickhouse/) - schema alternatives, compression, partitioning, skip indexes, and ABR tables.
- [Envoy access logging](https://www.envoyproxy.io/docs/envoy/latest/configuration/observability/access_log/usage) - access-log command operators.
- [Vector `kubernetes_logs` source](https://vector.dev/docs/reference/configuration/sources/kubernetes_logs/) and [Kafka sink](https://vector.dev/docs/reference/configuration/sinks/kafka/) - agent configuration and delivery behavior.
- [ClickHouse Kafka Engine](https://clickhouse.com/docs/en/engines/table-engines/integrations/kafka) - consuming from Kafka with materialized views.
