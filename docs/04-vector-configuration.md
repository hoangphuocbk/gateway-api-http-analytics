# Vector configuration

Vector is the contract boundary. It reads gateway access logs from Kubernetes.
It adds pod metadata, parses the gateway-specific format, validates ranges and
field lengths, and normalizes to the canonical event. It publishes valid events
and DLQ records to Kafka. The reference configuration is
[vector/agent.yaml](../vector/agent.yaml). This document explains its settings
and limitations.

## 1. Deployment model

Use a **DaemonSet** with one Vector agent per Kubernetes node:

- The agent reads `/var/log/pods` with a read-only mount.
- The agent persists checkpoints and disk buffers on a hostPath (for example
  `/var/lib/vector`).
- The agent watches pods/namespaces through RBAC.
- The agent knows its Kubernetes node name through the downward API
  (`VECTOR_SELF_NODE_NAME` by default).
- The agent operates only on labeled gateway data-plane pods.

A sidecar per gateway pod would improve per-pod isolation. However, it adds
resource overhead and duplicates configuration. The DaemonSet is the starting
point for node-level access-log collection.

The reference config is a **template**. It currently contains example values
`cluster = "prod-us"`, `region = "us-east-1"`, and `environment = "prod"` in the
VRL transform. It also contains example broker and topic names. Render these
values from Helm or deployment values for each cluster. Do not copy a shared
file by hand. See [Known gaps](#10-known-gaps) for the current env-injection
follow-up.

## 2. Pod label contract

Data-plane pods must carry:

```yaml
gateway-analytics: "true"
gateway-type: "kgateway"   # or "kong"
gateway-name: "public-gateway"
```

The source selects `gateway-analytics=true`. The parser uses `gateway-type` to
choose a profile and `gateway-name` as a dimension. Label only data-plane pods,
not controllers or unrelated workloads.

The current source can read every container in a selected pod. If a gateway pod
has non-access-log containers, refine the selector or add a container/path
filter so those lines do not become DLQ noise.

## 3. Source settings

Current source:

```yaml
sources:
  gateway_logs:
    type: kubernetes_logs
    extra_label_selector: "gateway-analytics=true"
    read_from: beginning
    max_line_bytes: 131072
    timezone: UTC
```

Notes:

- `read_from: beginning` replays existing selected-pod logs on first start.
  That can unexpectedly backfill old events into rollups. `end` avoids the
  backfill but can miss lines during rollout. Decide for each deployment and
  record the choice. Checkpoints resume from their positions either way.
- The reference config increases `max_line_bytes` because long user agents or
  referers can exceed the 32 KiB default. Keep it bounded. Giant lines still
  have a cost.
- `timezone: UTC` makes log timestamps and parsed event times consistent with the
  ClickHouse schema. Kong's `$time_local` includes its offset. The transform
  converts it to UTC.
- Checkpoints and the sink disk buffer live under `data_dir: /var/lib/vector` in
  the reference config.

## 4. Transform and parser behavior

The `normalize` remap first captures pod metadata. It then replaces the event
with the canonical schema. A `split` route sends records with `.dlq_reason` to
the DLQ and all others to the valid topic.

### Kgateway profile

The Kgateway branch parses the log line as JSON and maps the supplied fields:

- `start_time` -> `event_time` (UTC).
- `method`, `path` (query stripped), `protocol`.
- `response_code` -> `status`.
- `bytes_sent`, `bytes_received`.
- `total_duration` -> `duration_ms` (ms).
- `resp_backend_service_time` -> `upstream_ms` (ms). A missing value or `-`
  maps to `NULL`.
- `response_flags`, `response_code_details`.
- `req_x_forwarded_for`, `user_agent`, `request_id`, `authority`.
- `backendCluster` -> `service` and `upstream_cluster`.
- `backendHost` -> `upstream_host`.
- optional `route_name`, `downstream_remote_address`, `response_code_details`.

`service` is initially the raw Envoy cluster name. If your dashboards need a
clean service name, normalize it in Vector (for example, strip a
`kube/<namespace>/` prefix) or enrich from route metadata.

Recommended Kgateway format additions:

```yaml
route_name: "%ROUTE_NAME%"
downstream_remote_address: "%DOWNSTREAM_REMOTE_ADDRESS_WITHOUT_PORT%"
response_code_details: "%RESPONSE_CODE_DETAILS%"
```

Without `route_name`, route is empty. Without `downstream_remote_address`, the
parser uses the first XFF value as a fallback and marks it `xff_first`.

### Kong combined profile

The current Kong profile recognizes the classic Nginx combined line with an
optional trailing quoted XFF:

```text
remote_addr - remote_user [time_local] "request" status body_bytes_sent "referer" "user_agent" ["xff"]
```

It maps:

- peer address -> `client_ip` / `client_ip_source = remote_addr`.
- request line -> `method`, `path` (query stripped), `protocol`.
- status -> `status`. Body bytes -> `bytes_sent`.
- referer/user agent -> canonical fields. `-` -> empty.
- optional XFF -> `x_forwarded_for`.

Missing values: total duration, upstream duration, bytes received, route,
service, request ID, authority, response flags, and response-code details are
`NULL` or empty. The combined parser is a migration/degraded mode.

The regex does not unescape all escaped characters in user agent/referer beyond
normal capture behavior. Structured Kong logging is the preferred long-term
path. See the target mapping in
[02-data-model.md](02-data-model.md#structured-kong-target-not-implemented-in-the-reference-parser).

### Structured Kong profile (not implemented)

When a structured Kong log/plugin is available, add a **new parser profile**
under the same canonical contract. It should emit:

- latency and upstream latency fields in milliseconds.
- route and service identity.
- request ID, request length, upstream status/address, and authority.
- trusted client address information with an explicit source.

Add `log_format` and `parser_version` when you implement this profile. Keep the
combined profile available for migration. Mark records from the combined
profile as degraded.

### Common normalization behavior

- Vector generates `event_id` as UUIDv7. It does not derive it from the gateway
  request ID.
- `event_time` is the gateway time. ClickHouse adds `ingest_time`.
- The transform strips query strings from paths.
- The transform also strips query and fragment data from referers.
- The transform caps strings to limit attacker-controlled payload cost. See the
  table below.
- The transform tags client IPs from XFF as untrusted provenance. See
  [Trusted client IPs](#7-trusted-client-ips).

## 5. Validation and DLQ

### Validation rules

The reference transform validates before Kafka:

| Condition | Result |
|---|---|
| Kgateway JSON parse failure | DLQ `invalid_json` |
| Kgateway timestamp invalid | DLQ `invalid_start_time` |
| status missing or outside 100-599 | DLQ `invalid_status` |
| negative `bytes_sent` / `bytes_received` | DLQ `invalid_bytes_sent` / `invalid_bytes_received` |
| duration outside 0..4,294,967,295 ms | DLQ `invalid_duration_ms` |
| upstream duration outside range | DLQ `invalid_upstream_ms` |
| Kong combined regex/request-line/timestamp failure | DLQ specific reason |
| missing `gateway-name` label | DLQ `missing_gateway_name` |
| unknown `gateway-type` | DLQ `unknown_gateway_type` |

Invalid records retain `.dlq_reason` and `.dlq_raw` (the original line), plus the
normalized fields built before the failure. The current DLQ records do not
include `dlq_time` or `parser_version`. Add those when the source profile
includes a version.

### Field caps

The transform caps unbounded fields after parsing:

| Field | Maximum |
|---|---|
| `path` | 8192 |
| `authority` | 2048 |
| `user_agent` | 2048 |
| `referer` | 8192 |
| `request_id` | 256 |
| `x_forwarded_for` | 8192 |
| `upstream_host` | 512 |
| `response_code_details` | 4096 |
| `route` | 1024 |
| `service` | 1024 |
| `gateway_name` | 256 |
| `method` | 32 |
| `protocol` | 32 |
| `response_flags` | 128 |
| `upstream_cluster` | 1024 |

These limits are heuristics. Validate them against real traffic/attack profiles.
Do not let truncation silently corrupt fields that matter for correlation. For
example, avoid trimming `request_id` below the maximum legitimate length.

### DLQ handling

- Valid events go to `gateway.http.events.v1` (prefer per-environment topics).
- Parse/validation failures go to `gateway.http.events.dlq.v1` with `event_id`
  as the key.
- The DLQ contains raw access lines and potentially PII. Apply short retention
  and restricted ACLs.
- Alert on non-zero DLQ volume and track reasons.
- The DLQ is a Kafka topic, not a ClickHouse table. The analytics tables do not
  query the DLQ.

The ClickHouse Kafka Engine now uses `kafka_handle_error_mode = "stream"`, an
error table/MV, and a `schema_version = 1` gate with a quarantine table/MV. The
document [03-clickhouse-configuration.md](03-clickhouse-configuration.md)
documents those guardrails. The guardrails still need live setup and ordering
validation. Vector validation does not replace the ClickHouse schema contract.
Keep the Vector -> ClickHouse JSON contract test in CI.

## 6. Kafka sinks and delivery

Both the valid and DLQ sinks use these settings:

- JSONEachRow-compatible JSON encoding.
- zstd compression.
- `event_id` as the message key.
- A disk buffer (`when_full: block`).
- Kafka idempotent producer settings (`enable.idempotence = true`,
  `acks = all`).

The valid sink uses a 10 GiB disk buffer and batches up to 1000 events / 1 s.
The DLQ sink uses a 1 GiB buffer and batches up to 500 events / 5 s. Size these
against node log volume and outage tolerance. Do not request more disk than the
host can provide.

TLS/SASL appears as a commented production block on the valid sink. Enable
matching settings on both sinks with credentials from Kubernetes secrets.
Validate broker/topic names and consumer group names for each environment.

Delivery is at-least-once. Vector can retry batches, and Kafka/ClickHouse can
replay on crash/rebalance. The Kafka sink's idempotence reduces duplicates
during producer retries. It does not make the end-to-end pipeline exactly-once.

### Acknowledgment limitation

In Vector 0.63 the `kubernetes_logs` source does not support end-to-end
acknowledgements. A Vector crash can lose events already read from a log file
but not yet acknowledged by Kafka. The disk buffer protects accepted events and
Kafka retries, but not this source-side window. This limitation is acceptable
for operational analytics. For billing/audit, use a source with
acknowledgements or an independent authoritative archive.

### Event ID and deduplication

Vector generates `event_id` as UUIDv7. Kafka/ClickHouse retries preserve it. A
fresh Vector read of the same line after checkpoint loss generates a new ID. If
you require stronger dedup, derive a deterministic ID from
`(gateway_type, cluster, request_id)` where the gateway guarantees a unique
request ID. Combine it with shard-stable routing or a dedup stage.

## 7. Trusted client IPs

Current behavior:

- Kgateway: use `downstream_remote_address` if it is present and is a valid IP.
  Otherwise, use the first XFF value with `client_ip_source = xff_first`.
- Kong: use `remote_addr` (`remote_addr`). Otherwise, use the XFF fallback.

`xff_first` is not trustworthy in general. Behind an L4 load balancer, both the
immediate peer and `remote_addr` may be the load balancer. Before using IPs for
rate limiting, abuse blocking, or security analytics:

1. Define the trusted proxy chain/hop count at the gateway.
2. Prefer real-IP/trusted-proxy processing at the gateway.
3. Propagate an explicit, validated client address (with source provenance).
4. Alternatively, implement an allow-listed trusted-proxy algorithm in Vector.

Never treat `xff_first` as authoritative by default.

## 8. Configuration variables and deployment checklist

Variables that must be rendered per deployment:

| Variable | Where | Current reference |
|---|---|---|
| `cluster` | VRL / transform | example constant `prod-us` |
| `region` | VRL / transform | example constant `us-east-1` |
| `environment` | VRL / transform | example constant `prod` |
| Kafka bootstrap servers | both sinks | example hostnames |
| valid topic | valid sink | `gateway.http.events.v1` |
| DLQ topic | DLQ sink | `gateway.http.events.dlq.v1` |
| TLS/SASL credentials | sinks | commented / secrets |
| `data_dir` buffer path | source/sinks | `/var/lib/vector` |
| node name | downward API | `VECTOR_SELF_NODE_NAME` (source default) |

Production checklist:

- Add the pod labels and restart/redeploy gateway pods.
- Validate Vector RBAC for pods/namespaces and read-only mounts for `/var/log/pods`.
- Mount a hostPath with enough capacity for checkpoints and disk buffers.
- Insert the Vector image and configuration via your GitOps/Helm workflow.
- Create or validate Kafka topics, partitions, retention, ACLs, and
  consumer-group settings.
- Enable TLS/SASL and secrets. Restrict the DLQ topic.
- Add Vector component logging/alerts for buffer/error/drop events.
- Add parser tests for representative logs, malformed lines, IPv6, multi-value
  XFF, and oversized fields.
- Decide `read_from` explicitly. Document whether you intend historical
  backfill.

## 9. Validation and operations

Current validation:

```bash
vector validate --no-environment --skip-healthchecks vector/agent.yaml
```

This passes with Vector 0.63. The current transform includes the following
behavior:

- Valid timestamp/status/byte/duration checks and DLQ reasons.
- Typed locals and `truncate` for field-length caps.
- Null-safe handling of Kong status parsing.
- Query/fragment stripping from referers.

Testing also exercised sample normalization with Kgateway, Kong, malformed, and
`-`-valued records. A live Kubernetes source and Kafka sink still need an
integration test.

Operational monitoring:

- Vector component logs for send failures, dropped events, and buffer errors.
- DLQ volume and reasons.
- Checkpoint health and buffer disk usage.
- Configuration drift: labels, cluster/region/environment, topic names, parser
  version.

## 10. Known gaps

1. **Environment injection.** The reference transform contains example
   `cluster`/`region`/`environment` constants. Render them from deployment
   values before production. Validate non-empty/allowed values.
2. **Structured Kong parser.** The reference parser does not implement this
   profile. Combined logs remain degraded.
3. **Source format fields.** `log_format`/`parser_version` are not in the schema
   yet.
4. **Escaping.** Kong combined user-agent/referer unescaping is incomplete.
5. **Trusted proxy algorithm.** The transform marks the XFF fallback as
   untrusted. The fallback is still present. Do not use it for security
   decisions without a trust model.
6. **DLQ metadata.** DLQ records have no `dlq_time` or parser version.
7. **End-to-end acknowledgements.** The Kubernetes source does not support them.
8. **ClickHouse integration test.** Kafka stream-error capture, schema-version
   quarantine, consumer offsets, and MV setup ordering still need a live test.
9. **Contract test.** The Vector -> ClickHouse JSON contract test is not yet in
   CI.

## Related documents

- [Architecture overview](01-architecture.md)
- [Data model](02-data-model.md)
- [ClickHouse configuration](03-clickhouse-configuration.md)
- [Reference Vector config](../vector/agent.yaml)
