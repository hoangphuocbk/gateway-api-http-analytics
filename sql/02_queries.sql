-- Gateway API HTTP analytics: query cookbook (v1.1)
--
-- Query routing (the API/dashboard layer chooses the table):
--   * short/recent windows (start with <= 24-72 hours; tune from measured cost):
--       gateway_analytics.http_rollup_1m_all
--   * longer windows (up to 400 days):
--       gateway_analytics.http_rollup_1h_all
--   * one request / one path / one client:
--       gateway_analytics.http_events_all (always with a bounded time window)
--   Ranges crossing the 1m -> 1h boundary must use non-overlapping bounds; do
--   not sum both tables over the same buckets.
--
-- The *_all names are the Distributed read tables. On a single node, use the
-- corresponding table without the _all suffix.
--
-- Multi-cluster note: rollups carry cluster and environment as dimensions, and
-- the detail primary key starts with (cluster, environment, gateway_type,
-- namespace, service, event_time, route, event_id). Filter cluster/environment
-- whenever possible so unrelated deployments are not mixed and the primary
-- index can prune.
--
-- Metrics are at-least-once. Rollups can slightly overcount retried events
-- (and duplicates replayed across shards are not collapsed by
-- ReplacingMergeTree). Do not use them for billing or legal counts.
--
-- Service/route/namespace/gateway_name values below are illustrative. Use the
-- values your normalizer produces (for Kgateway, service normally starts as
-- the raw backendCluster until you normalize it).

-- ---------------------------------------------------------------------------
-- 1. Error rate by cluster/gateway/service in the last 15 minutes
-- ---------------------------------------------------------------------------
SELECT
    cluster,
    environment,
    gateway_type,
    namespace,
    service,
    sum(requests) AS total_requests,
    sumIf(requests, status >= 500) AS errors_5xx,
    round(100.0 * sumIf(requests, status >= 500) / nullIf(sum(requests), 0), 3) AS error_rate_pct,
    sumIf(requests, status = 429) AS errors_429
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 15 MINUTE
GROUP BY cluster, environment, gateway_type, namespace, service
HAVING sum(requests) >= 100
ORDER BY error_rate_pct DESC
LIMIT 25;

-- ---------------------------------------------------------------------------
-- 2. 5xx rate per minute for one route (spike / incident view)
-- ---------------------------------------------------------------------------
SELECT
    bucket,
    sum(requests) AS total_requests,
    sumIf(requests, status >= 500) AS errors_5xx,
    round(100.0 * sumIf(requests, status >= 500) / nullIf(sum(requests), 0), 2) AS error_rate_pct
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 2 HOUR
  AND cluster = 'prod-us'
  AND environment = 'prod'
  AND gateway_type = 'kgateway'
  AND namespace = 'gateway-system'
  AND gateway_name = 'public-gateway'
  AND service = 'orders'
  AND route = 'orders'
GROUP BY bucket
ORDER BY bucket;

-- Smooth the same view to 5-minute buckets for alerting. The 1-minute table is
-- still the source so that a short spike is not hidden.
SELECT
    toStartOfInterval(bucket, INTERVAL 5 MINUTE) AS bucket_5m,
    sum(requests) AS total_requests,
    sumIf(requests, status >= 500) AS errors_5xx,
    round(100.0 * sumIf(requests, status >= 500) / nullIf(sum(requests), 0), 2) AS error_rate_pct
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 6 HOUR
  AND cluster = 'prod-us'
  AND environment = 'prod'
  AND gateway_type = 'kgateway'
  AND namespace = 'gateway-system'
  AND gateway_name = 'public-gateway'
  AND service = 'orders'
GROUP BY bucket_5m
ORDER BY bucket_5m;

-- ---------------------------------------------------------------------------
-- 3. Which failure mode? Envoy response flags and HTTP status
-- ---------------------------------------------------------------------------
-- Kgateway/Envoy fills response_flags; Kong's combined log currently does not.
-- Common Envoy flags: UH (no healthy upstream), UF (upstream connect failure),
-- UT (upstream timeout), UO (upstream overflow), NR (no route), URX (retry
-- limit), LR (local reset), DC (downstream disconnect).
SELECT
    cluster,
    environment,
    gateway_type,
    status,
    response_flags,
    sum(requests) AS total_requests,
    sumIf(requests, status < 500) AS non_5xx_requests
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 1 HOUR
GROUP BY cluster, environment, gateway_type, status, response_flags
ORDER BY total_requests DESC
LIMIT 50;

-- ---------------------------------------------------------------------------
-- 4. Latency distribution by route, with coverage counts
-- ---------------------------------------------------------------------------
-- Kgateway always has gateway/upstream durations. Kong's combined format has
-- neither unless the structured log/plugin enrichment is enabled.
SELECT
    cluster,
    environment,
    gateway_type,
    namespace,
    gateway_name,
    service,
    route,
    latency_q[1] AS p50_ms,
    latency_q[2] AS p95_ms,
    latency_q[3] AS p99_ms,
    timed_requests,
    avg_ms
FROM (
    SELECT
        cluster,
        environment,
        gateway_type,
        namespace,
        gateway_name,
        service,
        route,
        quantilesMerge(0.5, 0.95, 0.99)(latency_quantiles) AS latency_q,
        sum(latency_requests) AS timed_requests,
        round(sum(latency_sum_ms) / nullIf(sum(latency_requests), 0), 1) AS avg_ms
    FROM gateway_analytics.http_rollup_1h_all
    WHERE bucket >= now() - INTERVAL 24 HOUR
    GROUP BY cluster, environment, gateway_type, namespace, gateway_name, service, route
)
WHERE timed_requests >= 100
ORDER BY p95_ms DESC
LIMIT 25;

-- ---------------------------------------------------------------------------
-- 5. Upstream latency (Kgateway; Kong only after enrichment)
-- ---------------------------------------------------------------------------
SELECT
    cluster,
    environment,
    gateway_type,
    namespace,
    gateway_name,
    service,
    route,
    upstream_q[1] AS p50_upstream_ms,
    upstream_q[2] AS p95_upstream_ms,
    upstream_q[3] AS p99_upstream_ms,
    timed_requests,
    avg_upstream_ms
FROM (
    SELECT
        cluster,
        environment,
        gateway_type,
        namespace,
        gateway_name,
        service,
        route,
        quantilesMerge(0.5, 0.95, 0.99)(upstream_quantiles) AS upstream_q,
        sum(upstream_requests) AS timed_requests,
        round(sum(upstream_sum_ms) / nullIf(sum(upstream_requests), 0), 1) AS avg_upstream_ms
    FROM gateway_analytics.http_rollup_1h_all
    WHERE bucket >= now() - INTERVAL 24 HOUR
      AND gateway_type = 'kgateway'
    GROUP BY cluster, environment, gateway_type, namespace, gateway_name, service, route
)
WHERE timed_requests >= 100
ORDER BY p95_upstream_ms DESC
LIMIT 25;

-- ---------------------------------------------------------------------------
-- 6. Find one request by X-Request-ID (or the gateway request id)
-- ---------------------------------------------------------------------------
-- Scope this to a short window and cluster/environment. The bloom filter on
-- request_id helps skip granules, but the detail table is ordered by
-- cluster/environment/gateway_type/namespace/service/time, not by request id.
-- Include known gateway_type/namespace/service filters so event_time is the
-- next primary-key column. Without them, this becomes a much wider scan. If a
-- global request-ID lookup is a first-class requirement, add a time-first
-- projection or a dedicated lookup table after measuring query logs.
SELECT
    event_time,
    cluster,
    environment,
    gateway_type,
    namespace,
    gateway_name,
    service,
    route,
    method,
    path,
    status,
    duration_ms,
    upstream_ms,
    response_flags,
    response_code_details,
    request_id,
    client_ip,
    upstream_cluster,
    upstream_host
FROM gateway_analytics.http_events_all
WHERE cluster = 'prod-us'
  AND environment = 'prod'
  AND gateway_type = 'kgateway'
  AND namespace = 'gateway-system'
  AND service = 'orders'
  AND event_time >= now() - INTERVAL 1 HOUR
  AND request_id = 'replace-with-request-id'
ORDER BY event_time DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 7. Drill into failing paths for one service
-- ---------------------------------------------------------------------------
-- The detail key now places event_time before route inside a service, so this
-- service + time query can use the primary index without a route filter.
SELECT
    path,
    status,
    response_flags,
    count() AS request_count,
    countIf(isNotNull(duration_ms)) AS timed_requests,
    if(
        countIf(isNotNull(duration_ms)) > 0,
        quantileIf(0.95)(assumeNotNull(duration_ms), isNotNull(duration_ms)),
        NULL
    ) AS p95_ms
FROM gateway_analytics.http_events_all
WHERE event_time >= now() - INTERVAL 1 HOUR
  AND cluster = 'prod-us'
  AND environment = 'prod'
  AND gateway_type = 'kgateway'
  AND namespace = 'gateway-system'
  AND service = 'orders'
  AND status >= 500
GROUP BY path, status, response_flags
ORDER BY request_count DESC
LIMIT 20;

-- ---------------------------------------------------------------------------
-- 8. Client / abuse view (short window; high-cardinality detail query)
-- ---------------------------------------------------------------------------
-- The rollups deliberately exclude IP addresses. Use this on a constrained
-- window with cluster/environment + service filters so the primary key can
-- prune. For continuous top-talker dashboards, add a dedicated short-retention
-- client rollup instead of scanning detail. The example below uses Kgateway,
-- whose service field is populated. Kong combined logs have an empty service
-- and no timing fields; enrich Kong or add a client rollup before relying on
-- this view for Kong.
SELECT
    client_ip,
    client_ip_source,
    count() AS request_count,
    sum(bytes_sent) AS total_bytes_sent,
    countIf(status = 429) AS requests_429
FROM gateway_analytics.http_events_all
WHERE event_time >= now() - INTERVAL 15 MINUTE
  AND cluster = 'prod-us'
  AND environment = 'prod'
  AND gateway_type = 'kgateway'
  AND namespace = 'gateway-system'
  AND service = 'orders'
GROUP BY client_ip, client_ip_source
ORDER BY request_count DESC
LIMIT 25;

-- ---------------------------------------------------------------------------
-- 9. Traffic and bandwidth trend (long-term, hourly)
-- ---------------------------------------------------------------------------
SELECT
    bucket,
    cluster,
    environment,
    gateway_type,
    sum(requests) AS total_requests,
    sum(bytes_sent) AS total_bytes_sent,
    round(sum(bytes_sent) / 1048576, 1) AS mib_sent
FROM gateway_analytics.http_rollup_1h_all
WHERE bucket >= now() - INTERVAL 7 DAY
GROUP BY bucket, cluster, environment, gateway_type
ORDER BY bucket, cluster, environment, gateway_type;

-- ---------------------------------------------------------------------------
-- 10. Coverage by gateway (use this to spot missing Kong enrichment)
-- ---------------------------------------------------------------------------
-- Runs on the 1m rollup using additive coverage counters, so it does not scan
-- detail by time only (which would skip the primary-key prefix).
SELECT
    cluster,
    environment,
    gateway_type,
    sum(requests) AS request_count,
    round(100.0 * sum(latency_requests) / nullIf(sum(requests), 0), 1) AS duration_pct,
    round(100.0 * sum(upstream_requests) / nullIf(sum(requests), 0), 1) AS upstream_pct,
    round(100.0 * sum(bytes_received_requests) / nullIf(sum(requests), 0), 1) AS bytes_received_pct,
    round(100.0 * sum(route_present_requests) / nullIf(sum(requests), 0), 1) AS route_pct,
    round(100.0 * sum(request_id_present_requests) / nullIf(sum(requests), 0), 1) AS request_id_pct,
    round(100.0 * sum(client_ip_present_requests) / nullIf(sum(requests), 0), 1) AS client_ip_pct
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 1 HOUR
GROUP BY cluster, environment, gateway_type;

-- ---------------------------------------------------------------------------
-- 11. Is new data arriving and how fresh is it? (synthetic/health check)
-- ---------------------------------------------------------------------------
-- staleness_seconds is based on bucket start and can be up to one bucket
-- behind; event_to_ingest_lag_seconds also exposes processing delay/clock skew.
SELECT
    cluster,
    environment,
    gateway_type,
    max(bucket) AS last_bucket,
    dateDiff('second', max(bucket), now()) AS staleness_seconds,
    max(max_event_time) AS latest_event_time,
    max(max_ingest_time) AS latest_ingest_time,
    dateDiff('second', max(max_event_time), max(max_ingest_time)) AS event_to_ingest_lag_seconds,
    count() AS rollup_rows
FROM gateway_analytics.http_rollup_1m_all
WHERE bucket >= now() - INTERVAL 1 HOUR
GROUP BY cluster, environment, gateway_type;

-- ---------------------------------------------------------------------------
-- 12. Compare a traffic window with the same window one day earlier
-- ---------------------------------------------------------------------------
-- Group by deployment identity so one cluster/gateway cannot hide another's
-- drop. Union the two windows and aggregate by period; no join is needed.
SELECT
    cluster,
    environment,
    gateway_type,
    gateway_name,
    sumIf(requests, period = 'recent') AS recent_requests,
    sumIf(requests, period = 'baseline') AS baseline_requests,
    round(
        100.0 * (sumIf(requests, period = 'recent') - sumIf(requests, period = 'baseline'))
        / nullIf(sumIf(requests, period = 'baseline'), 0),
        2
    ) AS change_pct
FROM
(
    SELECT
        cluster,
        environment,
        gateway_type,
        gateway_name,
        sum(requests) AS requests,
        'recent' AS period
    FROM gateway_analytics.http_rollup_1m_all
    WHERE bucket >= now() - INTERVAL 15 MINUTE
    GROUP BY cluster, environment, gateway_type, gateway_name

    UNION ALL

    SELECT
        cluster,
        environment,
        gateway_type,
        gateway_name,
        sum(requests) AS requests,
        'baseline' AS period
    FROM gateway_analytics.http_rollup_1m_all
    WHERE bucket >= now() - INTERVAL 1 DAY - INTERVAL 15 MINUTE
      AND bucket <  now() - INTERVAL 1 DAY
    GROUP BY cluster, environment, gateway_type, gateway_name
)
GROUP BY cluster, environment, gateway_type, gateway_name
ORDER BY change_pct ASC
LIMIT 50;
