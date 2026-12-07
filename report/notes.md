# Report notes (facts collected while building; the .docx report is written from these)

## Part A: replicas and routing

**Architecture:** `report/diagrams/architecture.png` (source `architecture.dot`).

**Replicas.** One `app` service with `deploy.replicas: 3` (Docker Compose scaling). One image runs the FastAPI HTTP app (:8000) and the gRPC server (:50051) in the same process. Compose names the containers `a3-app-1/2/3` = A/B/C.

**Envoy (`envoy/envoy-a-only.yaml`).** Two listeners: HTTP :10000 → cluster `http_replicas`, gRPC :10001 (codec HTTP2) → cluster `grpc_replicas`. Both clusters list only `a3-app-1` (A). B and C are running but appear in no cluster. Upstream gRPC also uses HTTP/2. There is no retry policy, and Envoy's circuit-breaker limits are raised to 100000 so they never trip.

**Replica identifier.**
- Logs: every app line has `"replica": "A"`. The Envoy access log has `replica` (from the `X-Replica` response header) and `upstream_host` (ip:port).
- Metrics: Prometheus scrapes each container separately and adds `replica="A|B|C"` as a target label (`telemetry/prometheus/prometheus.yml`). The app code needs no replica label.
- How a container knows its letter: it resolves `a3-app-1..N` in Docker DNS and picks the name whose IP is its own (`app/replica.py`). We tried a reverse DNS lookup first, but it only returned the container ID from /etc/hosts.

**Trace correlation.** Envoy creates `x-request-id` if the caller sent none and keeps the caller's id if it did (`preserve_external_request_id: true`). It forwards the id to the replica: HTTP middleware reads `X-Request-ID`, the gRPC interceptor reads `x-request-id` metadata. Both sides log it, so one Kibana search (`request_id: "<id>"`) returns the Envoy event and the replica event. Checked for HTTP and gRPC (`report/evidence/part-a-routing.txt`).

**Test operations (read-only).** HTTP `GET /events/{event_id}` and gRPC `BookingService/GetEvent`. GetEvent is new in A3 (A2's only RPC, BookTicket, writes). Both call the same `booking_logic.get_event()`.

**Shared vs per-replica state** (evidence: `report/evidence/part-a-shared-state.txt`):

| State | Where | Shared? | Effect when requests are spread over replicas |
|---|---|---|---|
| Events, bookings (data) | SQLite file on the `ticket-data` volume | Shared | Consistent: every replica sees the same seats. `BEGIN IMMEDIATE` locks the file, so two replicas cannot sell the last seat twice. |
| Idempotency records | `bookings.idempotency_key` (UNIQUE) in the same SQLite | Shared | Duplicate prevention still works: a booking made on A and retried on B with the same key returns the same booking_id with `replayed=true` (shown). |
| Rate-limit counts | Python memory in each replica (`rate_limit.py`) | Per replica | Each replica counts separately. A returned 429 while B accepted the same client (shown). With round robin, one client gets up to 3 × 20 = 60 bookings/min instead of 20, and the limit changes when replicas are added or removed. A restart also forgets the counts. Fix (not needed for the tests, which are read-only and not rate-limited): keep the counts in shared storage, e.g. a table in the DB or Redis. |
| Chaos/fault settings | Memory per replica | Per replica | A `/chaos/*` call through Envoy only changes the replica that received it. Useful in part D to slow down only B. |

**X-Forwarded-For fix.** Behind Envoy, the TCP peer is always Envoy, so the A2 limiter (keyed on `request.client.host`) would put every client into one bucket. Envoy (`use_remote_address: true`) appends the address it saw to `X-Forwarded-For`. The app uses the last entry only, because earlier entries come from the client and could be faked. Checked: after 20 bookings, a 21st with a fake `X-Forwarded-For: 1.2.3.4` still got 429.

**Limits.** SQLite works because all replicas share one Docker host. Across machines a database server (e.g. PostgreSQL) would be needed.

**Observed.** 30/30 HTTP and 30/30 gRPC calls through Envoy went to A. B and C answer `/health` and are scraped by Prometheus (all 4 targets up). A gRPC NOT_FOUND shows in Envoy's log as `response_code: 200` with `grpc_status: NotFound`: gRPC sends its status in the HTTP/2 trailers.

## Part B: observe the baseline

**Workload** (`clients/loadgen.py`, reused in C and D): HTTP `GET /events/1` and gRPC `GetEvent(1)` together, **50 req/s each for 60 s**. Open loop: asyncio starts request *i* at `start + i/rate` whether or not earlier ones have finished (`send_at_fixed_rate`). HTTP goes through `httpx.AsyncClient` (keep-alive pool). gRPC goes through ONE `grpc.aio` channel, i.e. one HTTP/2 connection to Envoy. Timeout 2 s. No retries: httpx never retries, and gRPC has `grpc.enable_retries=0`. No circuit breaker. Client p50/p95 are computed over successful requests (nearest rank). Each request id = `<label>-<HHMMSS>-<iface>-<n>`, which makes the Envoy-log cross-check in part D easy.

**Baseline result** (`report/evidence/b-baseline.txt`, `runs/b-baseline.json`; run 19:35:06–19:36:06 UTC = 00:35–00:36 local UTC+5 on the screenshots):

| Interface | Target / actual rps | Sent | OK | Failed | Client p50 | Client p95 | A / B / C |
|---|---|---|---|---|---|---|---|
| HTTP | 50 / 50.0 | 3000 | 3000 | 0 | 5.11 ms | 9.79 ms | 100 / 0 / 0 % |
| gRPC | 50 / 50.0 | 3000 | 3000 | 0 | 3.57 ms | 7.78 ms | 100 / 0 / 0 % |

The dashboard (`screenshots/b-baseline-dashboard.png`) agrees: A peaks at 50 req/s per interface and has a 100% share, while B and C are 0 everywhere (they show 0 rather than "no data", thanks to `or 0*up`). Server-side p50/p95: HTTP ≈1.5/3.2 ms, gRPC ≈0.57/2.1 ms. The client p95 is higher than the server p95 because it also includes the client, the network, and Envoy. The sampled in-flight gauges are mostly 0: a request takes ~1–3 ms, so at 50 req/s a 5 s scrape rarely catches one. The Little's-law average (handling seconds per second) shows ~0.085 HTTP and ~0.04 gRPC in flight on A. No errors.

**Dashboard** `telemetry/grafana/dashboards/a3-load-balancing.json` (uid `a3-load-balancing`). All rate/quantile windows are **30s** (stated in every panel title). Prometheus scrapes every 5 s. Queries (HTTP; gRPC uses `grpc_server_handled_total`, `grpc_server_in_flight`, `grpc_server_handling_seconds_*`, label `grpc_code`):

| Panel | PromQL |
|---|---|
| Request rate per replica | `sum by (replica) (rate(http_requests_total[30s])) or sum by (replica) (0 * up{job="ticket-app"})` |
| Share of traffic (%) | `100 * sum by (replica) (rate(http_requests_total[30s])) / scalar(sum(rate(http_requests_total[30s])))` (dashed line at 33.3%; hidden while the interface has < 0.5 req/s, so the legend mean covers only the run) |
| Share over selected range (%) | `100 * sum by (replica) (increase(http_requests_total[$__range])) / scalar(sum(increase(http_requests_total[$__range])))` |
| Active requests | sampled `sum by (replica) (http_requests_in_flight)`; average `sum by (replica) (rate(http_request_duration_seconds_sum[30s]))` |
| p50 / p95 (server side) | `1000 * histogram_quantile(0.95, sum by (replica, le) (rate(http_request_duration_seconds_bucket[30s])))` |
| Errors by status | `sum by (replica, status) (rate(http_requests_total{status!~"2.."}[30s])) > 0`; gRPC `grpc_code!="OK"` (only non-zero rates drawn, otherwise "0 errors") |
| Envoy requests per listener | `sum by (envoy_http_conn_manager_prefix) (rate(envoy_http_downstream_rq_total[30s]))` |
| Envoy active / healthy | `envoy_cluster_upstream_rq_active`, `envoy_cluster_membership_healthy`, `envoy_cluster_membership_total` |
| Envoy failures | `sum by (envoy_cluster_name) (rate(envoy_cluster_upstream_rq_xx{envoy_response_code_class="5"}[30s]))` and `rate(envoy_cluster_health_check_failure[30s])`. The cluster 5xx also counts gRPC calls Envoy could not deliver; the listener 5xx misses them, because the client gets HTTP 200 + grpc-status UNAVAILABLE (changed in part D) |

`replica` is a Prometheus target label (bounded: A/B/C). There are no request ids or other unique values in any metric label (`/metrics` and `/health` are not counted). Why a 30s window: it is short enough to show changes during a 60 s run, while still covering 6 scrapes and ~1500 requests per replica for the quantiles.

**Prometheus scrapes directly:** `screenshots/b-prometheus-targets.png`. Targets are a3-app-1/2/3:8000 (replica A/B/C) and envoy:9901/stats/prometheus, all up. They are not scraped through Envoy's balanced route.

**Envoy logs in Elasticsearch:** Envoy's JSON access log goes to stdout, Filebeat reads it (container `a3-envoy-1`), and `decode_json_fields` turns it into fields. Fields: `request_id`, `replica` (from the `X-Replica` response header), `upstream_host`, `upstream_cluster`, `response_code`, `grpc_status`, `response_flags`, `envoy_duration_ms`, `time`. One Kibana search per interface returns both events: `screenshots/b-kibana-http.png`, `b-kibana-grpc.png`, raw lines in `evidence/b-log-examples.txt` (these are the "two proxy/backend log examples").
- Note: Envoy's `@timestamp` is ~1.4 s after the app's, because Envoy flushes its access log in batches and `@timestamp` is when Filebeat read the line. The real request start time is in Envoy's `time` field (19:35:36.777Z vs the app's 19:35:36.778Z).
- A gRPC error still shows `response_code: 200` in Envoy's log (see part A NOT_FOUND). The gRPC status is in `grpc_status`.

**Setup changes made in part B:** Grafana 10.2.0 → 10.4.2. In 10.2.0, provisioned dashboards got no permissions ("Could not make user admin" bug), so anonymous viewing failed. Anonymous Viewer access is enabled so the dashboard can be viewed and screenshotted without logging in.

## Part C: round robin over A, B, C

**Config** `envoy/envoy-round-robin.yaml` = the A-only file plus B (`a3-app-2`) and C (`a3-app-3`) as endpoints in both clusters. All three have the same (default) weight, and `lb_policy: ROUND_ROBIN`. The gRPC listener was already `codec_type: HTTP2` (an HTTP connection manager, not a TCP proxy), and the upstream gRPC cluster uses `http2_protocol_options`. So Envoy sees every gRPC call as its own HTTP/2 request (stream) and picks a replica **per call**. With a TCP proxy, all calls on the loadgen's single connection would have gone to one replica. Switched with `ENVOY_CONFIG=round-robin docker compose up -d --force-recreate envoy`; `/clusters` shows all 6 endpoints healthy.

**Same workload** as the baseline (`python loadgen.py --label c-round-robin`; run c-round-robin-015423, 20:54:23–20:55:23 UTC = 01:54–01:55 local). Evidence: `evidence/c-round-robin.txt`, `runs/c-round-robin.json`, `screenshots/c-round-robin-dashboard.png`.

| Interface | Target / actual rps | Sent | OK | Failed | Client p50 | Client p95 | A / B / C (client count) | A / B / C % |
|---|---|---|---|---|---|---|---|---|
| HTTP | 50 / 50.0 | 3000 | 3000 | 0 | 5.09 ms | 9.83 ms | 1000 / 1001 / 999 | 33.3 / 33.4 / 33.3 |
| gRPC | 50 / 50.0 | 3000 | 3000 | 0 | 3.11 ms | 6.67 ms | 1000 / 1000 / 1000 | 33.3 / 33.3 / 33.3 |

Server side (Prometheus, whole run): HTTP p50 ≈1.6 ms and p95 ≈3.4–4.0 ms on every replica; gRPC p50 ≈0.56 ms and p95 ≈1.9–2.0 ms. Average in flight (whole run, Little's law) 0.025 / 0.026 / 0.028 for HTTP and 0.012 / 0.011 / 0.011 for gRPC. 0 errors. The dashboard shows each replica at 16.7 req/s, the share lines on the 33.3% dashed line, and share over the range 33.2 / 33.2 / 33.6 % (HTTP) and 33.2 / 33.1 / 33.7 % (gRPC). Envoy healthy = total = 3 for both clusters.

**Cross-check against the Envoy access logs** (Elasticsearch, `service_name:envoy` and request_id prefix `c-round-robin-015423-http-`, terms aggregation on `replica`): HTTP 3000 events, A 1000 / B 1001 / C 999; gRPC 3000 events, 1000 / 1000 / 1000. These are exactly the client's counts. (Prometheus `increase()` gives ~1050–1075 per replica because it extrapolates to the window edges and the window also holds a few manual test calls. So exact counts come from the client and the logs. Prometheus is for rates and shares.)

**Compared with the baseline / explanation:**
- **Share:** 100/0/0 → 33.3/33.3/33.3. Round robin is deterministic: it hands requests to A, B, C in turn, so with equal weights each gets 1/3 (up to ±1).
- **Why HTTP is 1001/999 and not exactly 1000:** Envoy runs 8 worker threads (`server.concurrency 8`), and each worker keeps its own round-robin position. gRPC used 1 connection (`grpc_ingress downstream_cx_total` = 4 incl. 3 manual calls), so 1 worker handled every call in strict A→B→C order. The HTTP client's keep-alive pool opened ~25 connections (31 incl. 6 manual curls), spread over several workers, each with its own rotation. Hence a ±1 difference. The same is why 6 quick `curl`s (each on a new connection) gave B, B, C, A, B, C.
- **Latency hardly changed** (HTTP client p95 9.79 → 9.83 ms, gRPC 7.78 → 6.67 ms; server p50 the same). 50 req/s is far below what one replica can handle: A alone averaged only ~0.07 HTTP requests in flight, i.e. it was idle >90% of the time. There was no queue to remove, so splitting the load makes each replica less busy but does not make one request faster. The small gRPC p95 drop and the B/C vs A server p95 differences are within run-to-run noise. Note also that p95 is interpolated inside histogram buckets (2.5–5 ms), so ±0.5 ms is not meaningful.
- **Active requests:** total work is the same. Whole-run average in flight went from 0.070 on A alone to ≈0.026 on each of A, B, C (sum 0.079) for HTTP, and from 0.033 to ≈0.011 each (sum 0.034) for gRPC. Each replica now carries a third. (The dashboard's 30 s average peaks at 0.085 for A in the baseline. The numbers here are for the whole run: `sum by (replica) (rate(http_request_duration_seconds_sum[70s]))` evaluated 10 s after the run ends. The same query is used for every run in part D.)
- **Errors:** 0 in both runs. What round robin buys here is capacity headroom and redundancy, not lower latency at this load.

## Part D: experiments

All three start from the part C setup (same replicas, same Envoy file with one change each) and use **the same workload** (`loadgen.py` defaults: HTTP `GET /events/1` + gRPC `GetEvent(1)`, 50 req/s each, 60 s, open loop). HTTP and gRPC are reported separately. **No client retries** (httpx never retries; gRPC `grpc.enable_retries=0`), **no retries in Envoy** (no `retry_policy` on any route), and **no circuit breaking** (Envoy's thresholds raised to 100000 so they never trip; the client has none). Evidence per run: `evidence/<label>.txt` (client results, Prometheus per-replica numbers for the whole run, Envoy access-log counts from Elasticsearch, Envoy's endpoints) and `screenshots/<label>-dashboard.png` (dashboard over the run's time range).

Per-replica server numbers below are for the whole run. Quantiles use `histogram_quantile` over `increase(..._bucket[70s])`. Average in flight uses `rate(..._seconds_sum[70s])` (Little's law: handling seconds per second = average number of requests in progress), evaluated 10 s after the run ends.

### D1. Weighted round robin 2:1:1 (`envoy/envoy-weighted.yaml`, run d1-weighted-020921, 21:09:21–21:10:21 UTC)

Change: `load_balancing_weight: 2` on A, 1 on B and C, in both clusters (`ROUND_ROBIN` kept).

**Prediction:** A 50%, B 25%, C 25% (2/4, 1/4, 1/4) for both interfaces, i.e. A 25 req/s and B, C 12.5 req/s each. A should have about twice the active requests of B or C (same time per request, twice the rate). Latency should stay the same as in part C, because even 25 req/s keeps A nearly idle.

**Observed:**

| | A / B / C requests (client) | Share % | Avg in flight A / B / C | Server p50 A / B / C | Client p50 / p95 |
|---|---|---|---|---|---|
| HTTP | 1499 / 752 / 749 | 50.0 / 25.1 / 25.0 | 0.039 / 0.019 / 0.019 | 1.68 / 1.71 / 1.66 ms | 4.99 / 9.69 ms (C: 5.09 / 9.83) |
| gRPC | 1500 / 750 / 750 | 50.0 / 25.0 / 25.0 | 0.021 / 0.009 / 0.009 | 0.72 / 0.64 / 0.63 ms | 3.49 / 7.58 ms (C: 3.11 / 6.67) |

Envoy access logs in ES give exactly the same counts. On the dashboard, A runs at 25 req/s and B and C at 12.5, and the share lines sit at 50 / 25 / 25.

**Explanation:** Envoy's weighted round robin is deterministic (a scheduler that gives each host turns in proportion to its weight), so the split is exactly 2:1:1. Active requests follow Little's law: in flight = rate × time per request. A has twice the rate and the same ~1.7 ms, so twice the in-flight (0.039 vs 0.019). Latency did not change, because A at 25 req/s × ~1.7 ms is busy only ~4% of the time, so there is still no queue. The ±1 ms in client p95 is run-to-run noise. Weights only make sense if A really has more capacity than B and C. Here all three are identical, so 2:1:1 just puts more load on A for nothing.

### D2. Least request vs round robin, fixed 100 ms delay on B (`envoy-round-robin.yaml` vs `envoy-least-request.yaml`)

Fault: `scripts/set_read_delay.sh a3-app-2 100`. B (only) sleeps 100 ms in `GET /events/{id}` and `GetEvent` (`app/read_delay.py`, set through a test-only `/chaos/read-delay` endpoint on that one container, in memory). The same delay was on for both runs (d2-rr-delay-021141, 21:11:41–21:12:41; d2-lr-delay-021357, 21:13:57–21:14:58), then removed.

**Prediction:** round robin ignores speed, so B keeps 33%. B's in flight ≈ 16.7 req/s × 0.1 s ≈ 1.7, and a third of all requests take >100 ms, so client p95 > 100 ms. Least request should send fewer requests to B, because B usually has more requests open than A or C.

**Observed:**

| Run / interface | A / B / C share % | B avg in flight (A, C) | Client p50 | Client p95 |
|---|---|---|---|---|
| RR HTTP | 33.3 / 33.4 / 33.3 | 1.51 (0.025, 0.025) | 6.46 ms | 108.67 ms |
| RR gRPC | 33.3 / 33.3 / 33.3 | 1.48 (0.010, 0.010) | 3.84 ms | 105.18 ms |
| LR HTTP | 39.9 / 18.4 / 41.7 | 0.87 (0.033, 0.036) | 5.46 ms | 107.28 ms |
| LR gRPC | 40.1 / 18.1 / 41.8 | 0.83 (0.015, 0.016) | 3.47 ms | 104.72 ms |

No errors in either run. On the dashboard, B's rate falls from 16.7 to ~9 req/s under LR while A and C rise to ~20. B's active requests (30 s average) drop from ~1.7 to ~1.0.

**Explanation:**
- **Round robin** gives B its turn regardless, so B's share stays 33.3%. Little's law: 16.7 req/s × 0.1 s = 1.67 in flight (measured 1.5 over the whole run, including the ramp up and down).
- **Least request.** With equal weights, Envoy uses "power of two choices": it picks 2 hosts at random and sends the request to the one with fewer active requests (`rq_active`, counted per host across all Envoy workers). B is usually busy (≈1 open request) while A and C are usually at 0, so B loses most comparisons, and its share drops to ~18%. It is not 0 because the 2 random picks are independent: both picks are B 1/9 of the time (11%). Also, when B happens to have 0 open requests it ties with A/C and can be chosen. That adds up to the ~18% we see. The check: 9.2 req/s × 0.1 s = 0.92 ≈ the measured 0.85 in flight.
- **Client p95 hardly changed** (108.7 → 107.3 ms HTTP, 105.2 → 104.7 ms gRPC). p95 is the time that 95% of requests beat. As long as more than 5% of requests go to B (18% here), p95 is still a B request (~100 ms + overhead). Least request did help the typical request (p50 6.46 → 5.46 ms HTTP), cut the number of slow requests from 1001 to 552 (HTTP), and nearly halved B's queue. To also fix p95, B would have to get < 5%. Ways to do that: compare all hosts (`choice_count: 3`) or eject slow hosts (outlier detection). (Not tested; these are the next things to try.)
- **Server-side p50/p95 for B shows 175 / 243 ms, not ~100 ms.** This is a histogram limit, not the app. The buckets are …, 0.1 s, 0.25 s, …, and every B request takes just over 100 ms, so all of them fall in the 0.1–0.25 s bucket. `histogram_quantile` assumes values are spread evenly inside a bucket, so p50 = the middle (175 ms) and p95 = 242.5 ms. The client measurement (~105 ms) is the true one. Finer buckets around 100 ms would fix this.

### D3. Failure and recovery with active health checks (`envoy/envoy-health-check.yaml`, run d3-failover-021842, 21:18:42–21:19:42 UTC)

Health-check settings (same for both clusters):

| Setting | Value | HTTP cluster | gRPC cluster |
|---|---|---|---|
| check | | `GET /health` on :8000, must be 200 | `grpc.health.v1.Health/Check` on :50051 (standard gRPC health service, added to each replica) |
| interval | 2 s | | |
| timeout | 1 s | | |
| unhealthy_threshold | 2 failed checks in a row → removed | | |
| healthy_threshold | 2 passed checks in a row → back | | |
| no_traffic_interval | 2 s (default would be 60 s while a cluster has no traffic) | | |
| dns_refresh_rate (STRICT_DNS) | 5 s (Envoy's default, written out) | | |

Health checks are not counted in the app's metrics or logs (`/health` is a quiet path; the interceptor skips `grpc.health.v1.Health`). Envoy writes each health event (eject / add back) as a JSON line to stdout, so Filebeat also ships them to Elasticsearch. Kibana `health_checker_type:* and host.socket_address.address:"172.20.0.4"` shows B's 2 ejections and 2 add-backs (`screenshots/d3-kibana-health-events.png`).

Procedure (`python scripts/failover_test.py`): same workload; `docker stop a3-app-2` at +15 s and `docker start a3-app-2` at +35 s; Envoy's `/clusters` read every 0.25 s. Timeline (`evidence/d3-failover-timeline.txt`; t = seconds after `docker stop`):

| t (s) | What happened |
|---|---|
| 0.00 | `docker stop a3-app-2` (returned at +0.67: container stopped) |
| 0 → 5.3 | client failures in seconds 14–19 of the run: 14–17 per second per interface (≈1/3 of 50 req/s), and 2–4 in second 14, when B stopped. A and C stay at ~17 req/s each. From second 20 (after ejection) A and C get 25 req/s each and nothing fails |
| +5.27 | Envoy: B `/pending_dynamic_removal`. Docker DNS no longer returns `a3-app-2`, but Envoy keeps a host that is still health-check healthy |
| **+5.28 / +5.29** | **Envoy health event `eject_unhealthy_event` (failure_type NETWORK_TIMEOUT), gRPC and HTTP clusters** |
| +5.34 | end of the last second with client failures. No failures after this |
| +10.38 | B removed from Envoy's host list (DNS gone + failed checks) |
| +20.00 | `docker start a3-app-2` |
| +21.11 | B's log: "Replica B started" (HTTP and gRPC ready) |
| **+25.25** | **Envoy `add_healthy_event` (`first_check: true`), both clusters; `/clusters` shows B healthy** |
| +25.34 | client: B answers again (3 answers in that second, then 16–17 req/s for each of A, B, C) |

Result: HTTP 85 of 3000 failed (2.83%, all `503`), gRPC 84 of 3000 failed (2.80%, all `UNAVAILABLE`). No failures during the recovery. Client p95 of successful requests: 12.24 ms HTTP, 8.95 ms gRPC (A and C carried 25 req/s each while B was out). B's share was 18.8% / 18.9%: B was out for ~25 of 60 s, and 33.3% × 35/60 ≈ 19.4%. In the Envoy access logs, the 85 / 84 failed requests all have `response_flags: UF` (upstream connection failure), `upstream_host` = B's old IP and no `replica`. HTTP ones have `response_code: 503`. gRPC ones have `response_code: 200` + `grpc_status: Unavailable` (gRPC sends errors in the trailer). Envoy took 0–1000 ms for each (p50 ≈ 0.5 s): early ones were refused at once, later ones waited for the 1 s `connect_timeout`. Envoy's cluster counters match exactly: `upstream_rq_503` / `upstream_rq_pending_failure_eject` = 85 (http_replicas) and 84 (grpc_replicas). The dashboard's Envoy row shows healthy hosts 3 → 2 → 3 and the cluster 5xx / failed health checks spike. The listener 5xx count misses the gRPC failures (HTTP 200), which is why the panel uses the cluster's 5xx counter.

**Prediction vs timings, related to the settings:**
- **Detection (ejection) took 5.3 s.** A stopped container's IP does not answer at all, so each check waits the full 1 s timeout (NETWORK_TIMEOUT). Envoy waits `interval` after a check finishes before starting the next. So: wait for the next check (0–2 s) + timeout 1 s → failure 1, + interval 2 s + timeout 1 s → failure 2 = `unhealthy_threshold` → eject. That gives 4–6 s, and 5.3 s is inside that range. Expected errors ≈ B's 16.7 req/s × 5.3 s ≈ 88 per interface; measured 85 and 84. With interval 1 s / timeout 0.5 s it would be ~2–3 s and ~40 errors. The cost is more health-check traffic.
- **Recovery took 4.1 s after B was ready** (+21.11 → +25.25), not the 2 × 2 s that `healthy_threshold 2` suggests. B had been removed from the cluster completely (its DNS name disappeared while it was down). When B is back, the next DNS refresh (every 5 s) adds it as a *new* host. Envoy health-checks a new host right away, and one passed check is enough for a new host (event `first_check: true`). So recovery = wait for the next DNS refresh (0–5 s) + one check (a few ms). `healthy_threshold` would apply if B had stayed in the host list while failing (e.g. a hung process whose name still resolves): then 2 passes, 2 s apart.
- **No errors on the way back in:** Envoy only sends traffic to B after a health check passes, so requests never hit B while its app was still starting (container up at +20.5, app ready at +21.1).
- Without active health checks, Envoy would have kept sending a third of the traffic to the dead IP until the DNS refresh removed it. (In this setup, Envoy keeps a host that is still "healthy" while its DNS entry is gone. That is the `/pending_dynamic_removal` state.)

### Summary table

| Run / interface | Policy and fault | Target / actual rps | A / B / C share (%) | Client p95 (ms) | Error rate | Explanation |
|---|---|---|---|---|---|---|
| c-round-robin HTTP | RR, equal weights (part C) | 50 / 50.0 | 33.3 / 33.4 / 33.3 | 9.83 | 0% | strict turns; ±1 from per-worker rotation |
| c-round-robin gRPC | RR, equal weights (part C) | 50 / 50.0 | 33.3 / 33.3 / 33.3 | 6.67 | 0% | per-call (HTTP/2) RR on one connection |
| d1-weighted HTTP | Weighted RR 2:1:1 | 50 / 50.0 | 50.0 / 25.1 / 25.0 | 9.69 | 0% | turns in proportion to weight; A 2× in flight, latency same (low load) |
| d1-weighted gRPC | Weighted RR 2:1:1 | 50 / 50.0 | 50.0 / 25.0 / 25.0 | 7.58 | 0% | same as HTTP |
| d2-rr-delay HTTP | RR, B +100 ms | 50 / 50.0 | 33.3 / 33.4 / 33.3 | 108.67 | 0% | RR ignores speed; B 1.5 in flight; 33% slow → p95 slow |
| d2-rr-delay gRPC | RR, B +100 ms | 50 / 50.0 | 33.3 / 33.3 / 33.3 | 105.18 | 0% | same as HTTP |
| d2-lr-delay HTTP | Least request, B +100 ms | 50 / 50.0 | 39.9 / 18.4 / 41.7 | 107.28 | 0% | B loses most 2-choice comparisons; still >5% slow → p95 unchanged, p50 better |
| d2-lr-delay gRPC | Least request, B +100 ms | 50 / 50.0 | 40.1 / 18.1 / 41.8 | 104.72 | 0% | same as HTTP |
| d3-failover HTTP | RR + active HC; B stopped 15 s, started 35 s | 50 / 50.0 | 39.2 / 18.8 / 39.1 (+2.8 failed) | 12.24 | 2.83% (85) | errors only until ejection at +5.3 s (2 × (2 s + 1 s timeout)); back +4.1 s after ready (DNS 5 s + 1st check) |
| d3-failover gRPC | RR + active HC; B stopped 15 s, started 35 s | 50 / 50.0 | 39.2 / 18.9 / 39.1 (+2.8 failed) | 8.95 | 2.80% (84) | same timings (both clusters checked on the same schedule) |

### Cross-check against the Envoy access logs

Distribution checked: **d2-lr-delay** (the uneven one). Query: Elasticsearch `service_name: envoy` AND `request_id` prefix `d2-lr-delay-021357-http-` (and `-grpc-`), terms aggregation on `replica` (command in README).

| | Client (x-replica answers) A / B / C | Envoy access log A / B / C (events) |
|---|---|---|
| HTTP | 1196 / 552 / 1252 (3000) | 1196 / 552 / 1252 (3000) |
| gRPC | 1204 / 543 / 1253 (3000) | 1204 / 543 / 1253 (3000) |

They are identical. The same check matches exactly for every other run too (in each `evidence/<label>.txt`), including d3, where the 85 / 84 failures show up as Envoy events without a replica. The Prometheus request counts are a little higher (e.g. 1276 / 592 / 1365 for HTTP). `increase()` extrapolates to the window edges, so Prometheus is used for rates and shares, and the logs for exact counts.

### Conclusions

- **HTTP: least request + active health checks.** For this API's short, similar requests, round robin and least request give the same even split while all replicas are healthy (part C). But least request moves load away from a slow replica on its own (B 33% → 18%, B's queue 1.5 → 0.85, better p50) at no cost. Active `/health` checks stop the errors within ~5 s of a replica dying and keep traffic away from it until it is ready again.
- **gRPC: the same (least request + gRPC health checks), and the listener must stay HTTP/2-aware.** gRPC clients keep one long-lived connection. With a TCP (L4) proxy, every call on it would go to the same replica. Because Envoy terminates HTTP/2 and balances each call (stream), the single loadgen connection was spread 1000/1000/1000. Least request matters even more for gRPC in general, because call durations vary more (streams, heavy calls), and counting open calls reflects that.
- **A workload where I would choose differently: the rate-limited booking endpoint (`POST /events/{id}/bookings`).** The rate limiter is in memory per replica (part A), so with RR or LR a client gets 20 × 3 = 60 bookings/min instead of 20. Here I would use a hash on the client IP (Envoy `RING_HASH` on `x-forwarded-for`), so each client always lands on the same replica and its counter is correct. The cost: less even load, and clients are re-mapped when a replica goes away. The proper fix is a shared limiter store. (A second example: replicas on unequal machines → weighted RR, as in D1.)
- **If Envoy stops:** it is the single entry point, so both interfaces fail immediately even though A, B and C are healthy. HTTP gets connection refused and gRPC gets `UNAVAILABLE` (`evidence/d-envoy-stopped.txt`). Prometheus still scrapes the replicas directly, so the dashboard shows Envoy's target down and traffic at 0, with the replicas fine. Compose's `restart: always` only restarts Envoy if it crashes. **Improvement:** run two Envoy instances (identical config) behind one address, e.g. a floating IP with keepalived/VRRP or a cloud load balancer with health checks, so the second takes over when the first stops. (A client-side fallback to the second Envoy is the simpler alternative.)
