# Ticket Booking: Load Balancing and Observability (ESD Assignment 3)

This extends the Assignment 2 ticket booking app (FastAPI HTTP API + gRPC booking service, shared SQLite, Prometheus/Grafana, Filebeat/Elasticsearch/Kibana). Envoy now spreads HTTP requests and gRPC calls across three replicas of the app, A, B and C.

## What changed since A2

- **One image, both interfaces.** In A2, HTTP (`ticket-app`) and gRPC (`booking-grpc`) were two containers. In A3, every replica must offer both, so `main.py` starts the gRPC server inside the same process (`grpc_server.start_grpc_server()`). HTTP is on port 8000 (and `/metrics`), gRPC on 50051.
- **Three replicas with Docker Compose scaling.** `deploy.replicas: 3` on the `app` service. The fixed project name `a3` makes the containers `a3-app-1` (A), `a3-app-2` (B) and `a3-app-3` (C).
- **Replica identifier.** Each container looks up `a3-app-1/2/3` in Docker's DNS, finds the one with its own IP, and calls itself A, B or C (`app/replica.py`). It writes this into every log line (`replica`), into a response header (`X-Replica` for HTTP, `x-replica` metadata for gRPC), and Prometheus adds a `replica` label when it scrapes each container.
- **Read-only gRPC method `GetEvent`.** Added to `booking.proto` as the gRPC test operation (the HTTP one is `GET /events/{event_id}`). A2's only RPC, `BookTicket`, writes, and sending it at a fixed rate would sell out the events in seconds.
- **Envoy** in front (`envoy/`), with JSON access logs that include the selected replica and the request id.
- **One log line per request** on the app side (`HTTP request finished` / `gRPC call finished`), so one Kibana search for a `request_id` finds both Envoy's line and the replica's line.
- **`http_requests_in_flight`** gauge added (gRPC already had `grpc_server_in_flight`).
- **gRPC health service** (`grpc.health.v1.Health`, from `grpcio-health-checking`) on every replica, for Envoy's active gRPC health check in part D. Health checks (`/health` and the gRPC one) are not counted in the metrics or logged.
- **Test-only read delay** (`app/read_delay.py`, `POST /chaos/read-delay?ms=N`): makes `GET /events/{id}` and `GetEvent` slower on ONE replica, for the least-request experiment.
- **Rate limiter key** is the client IP from the last `X-Forwarded-For` entry, which Envoy adds. Without it, every request would seem to come from Envoy's IP.

## Project structure

```
docker-compose.yml          # app (x3), envoy, prometheus, grafana, elasticsearch, kibana, filebeat
app/
  main.py                   # http app (fastapi), starts the grpc server too
  grpc_server.py            # grpc service: GetEvent (new) + BookTicket, metrics interceptor
  booking_logic.py, db.py   # shared business rules + sqlite (unchanged from a2)
  metrics.py                # all prometheus metrics (http + grpc + business)
  replica.py                # works out A / B / C
  read_delay.py             # part d: test-only fixed delay on one replica
  json_logging.py           # json log format, now with "replica"
  rate_limit.py             # in-memory sliding-window limiter (unchanged from a2)
  protos/booking.proto
envoy/
  envoy-a-only.yaml         # part a/b: all traffic to A
  envoy-round-robin.yaml    # part c: A, B, C, equal-weight round robin
  envoy-weighted.yaml       # part d1: weights 2:1:1
  envoy-least-request.yaml  # part d2: least request
  envoy-health-check.yaml   # part d3: round robin + active health checks
clients/
  loadgen.py                # fixed-rate test client (parts b, c, d)
  grpc_client.py            # manual grpc calls through envoy (get / book)
  booking_pb2*.py           # generated stubs
scripts/
  check_shared_state.sh     # part a evidence: idempotency shared, rate limit per replica
  set_read_delay.sh         # part d2: give one replica a fixed delay
  failover_test.py          # part d3: stop / start B during a load test, record the timeline
telemetry/                  # prometheus, grafana (dashboard a3-load-balancing.json), filebeat config
report/
  ESD_Assignment3_Report.docx  # the report
  diagrams/, screenshots/, evidence/   # figures and raw outputs (evidence/runs/*.json = loadgen results)
```

## Setup

Requires Docker Desktop and Python 3.10+ on the host.

```bash
docker compose up -d --build
pip install -r clients/requirements.txt
```

| What | Where |
|---|---|
| HTTP through Envoy | http://localhost:10000 (e.g. `/events/1`, `/docs`) |
| gRPC through Envoy | localhost:10001 |
| Envoy admin / metrics | http://localhost:9901 (`/clusters`, `/stats/prometheus`) |
| Prometheus | http://localhost:9090 (Status → Targets: A, B, C, Envoy) |
| Grafana (admin / admin; view without login) | http://localhost:3000, dashboard "A3 Load Balancing (per replica)" |
| Kibana | http://localhost:5601 |

Kibana needs a data view once (or create `filebeat-*` in the Kibana UI):

```bash
curl -X POST localhost:5601/api/data_views/data_view -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"data_view":{"id":"filebeat","title":"filebeat-*","timeFieldName":"@timestamp"}}'
```

The replicas publish no ports. Clients go through Envoy, and Prometheus scrapes each replica on the Docker network. To call one replica directly, use `docker exec`, for example:

```bash
docker exec a3-app-2 python -c "import urllib.request;print(urllib.request.urlopen('http://localhost:8000/health').read().decode())"
```

gRPC code generation (client stubs; the image runs the same command at build time):

```bash
python -m grpc_tools.protoc -I app/protos --python_out=clients --grpc_python_out=clients app/protos/booking.proto
```

## Choosing the Envoy configuration

`ENVOY_CONFIG` selects `envoy/envoy-<name>.yaml`. Envoy is recreated with the new file; the replicas keep running.

```bash
ENVOY_CONFIG=a-only docker compose up -d --force-recreate envoy    # part a/b (default)
ENVOY_CONFIG=round-robin docker compose up -d --force-recreate envoy   # part c: A, B, C equal round robin
ENVOY_CONFIG=weighted docker compose up -d --force-recreate envoy      # part d1: 2:1:1
ENVOY_CONFIG=least-request docker compose up -d --force-recreate envoy # part d2
ENVOY_CONFIG=health-check docker compose up -d --force-recreate envoy  # part d3
```

## Part A: replicas and routing

```bash
# test operations through envoy: each answer says which replica handled it
curl -i localhost:10000/events/1 -H "X-Request-ID: demo-http-1"
python clients/grpc_client.py get --event-id 1 --request-id demo-grpc-1
python clients/grpc_client.py get --event-id 99            # NOT_FOUND

# all three replicas are running and healthy; envoy only knows A
docker compose ps app
curl -s localhost:9901/clusters | grep -E "::(cx_active|health_flags)"

# shared vs per-replica state (idempotency shared, rate limit per replica)
sh scripts/check_shared_state.sh
```

## Part B: baseline (A only)

The workload, reused in parts C and D: **HTTP `GET /events/1` and gRPC `GetEvent(event_id=1)` at the same time, 50 requests/s each, for 60 s**, sent at a fixed rate (open loop: a request is started every 20 ms without waiting for earlier answers). Timeout 2 s, no client retries, no circuit breaker.

```bash
ENVOY_CONFIG=a-only docker compose up -d --force-recreate envoy
cd clients
python loadgen.py --label b-baseline            # defaults: --interface both --rate 50 --duration 60
```

`loadgen.py` prints, per interface, the target and actual rate, requests sent, successes, failures, error rate, client p50/p95 (successful requests), and how many answers came from each replica (`x-replica`). It saves the same to `report/evidence/runs/<label>.json`, with the UTC start and end time. Every request carries the request id `<label>-<time>-<http|grpc>-<n>`.

To read one run in Grafana, set the dashboard time range to that run (the "share over the selected time range" panels then show exactly that run's shares).

Kibana (Discover, data view `filebeat-*`), one search per interface returns the Envoy event and the replica event:

```
request_id:"b-baseline-003506-http-1500"
request_id:"b-baseline-003506-grpc-1500"
```

## Part C: round robin over A, B, C

`envoy/envoy-round-robin.yaml` adds B and C to both clusters with equal weight (`ROUND_ROBIN`). The gRPC listener is HTTP/2, so each gRPC call is balanced separately.

```bash
ENVOY_CONFIG=round-robin docker compose up -d --force-recreate envoy
curl -s localhost:9901/clusters | grep health_flags      # 6 endpoints (3 http, 3 grpc), all healthy
cd clients
python loadgen.py --label c-round-robin                    # same workload as part B
```

Cross-check one run's distribution against Envoy's access logs (count Envoy events per replica for the run's request ids; use the run id that loadgen prints):

```bash
curl -s 'localhost:9200/filebeat-*/_search' -H 'Content-Type: application/json' -d '{
  "size": 0,
  "query": {"bool": {"filter": [{"term": {"service_name": "envoy"}},
                                {"prefix": {"request_id": "c-round-robin-015423-http-"}}]}},
  "aggs": {"by_replica": {"terms": {"field": "replica"}}}}'
```

In Kibana: `service_name:envoy and request_id:c-round-robin-015423-http-*`, then click the `replica` field to see its top values.

## Part D: experiments

Each experiment starts from the part C setup and uses the same workload (`loadgen.py` defaults). Client retries are off (httpx and gRPC), Envoy has no retry policy, and its circuit-breaker limits are set too high to trip. After switching the Envoy config, wait until `curl -s localhost:9901/clusters | grep health_flags` shows 6 healthy endpoints. Each run's results go to `report/evidence/runs/<label>.json`.

```bash
# d1: weighted round robin 2:1:1 (A gets 2 turns for every 1 of B and C)
ENVOY_CONFIG=weighted docker compose up -d --force-recreate envoy
(cd clients && python loadgen.py --label d1-weighted)

# d2: fixed 100 ms delay on B, first with round robin, then with least request
scripts/set_read_delay.sh a3-app-2 100
ENVOY_CONFIG=round-robin docker compose up -d --force-recreate envoy
(cd clients && python loadgen.py --label d2-rr-delay)
ENVOY_CONFIG=least-request docker compose up -d --force-recreate envoy
(cd clients && python loadgen.py --label d2-lr-delay)
scripts/set_read_delay.sh a3-app-2 0                 # back to normal

# d3: failure and recovery with active health checks
#     (interval 2s, timeout 1s, unhealthy_threshold 2, healthy_threshold 2)
ENVOY_CONFIG=health-check docker compose up -d --force-recreate envoy
python scripts/failover_test.py                      # load test; stops B at +15 s, starts it at +35 s
                                                     # -> report/evidence/d3-failover-timeline.txt
```

Failure / recovery by hand (with the health-check config):

```bash
docker stop a3-app-2                                       # B goes down
curl -s localhost:9901/clusters | grep -E 'a3-app-2|health_flags'   # B: /failed_active_hc after ~5 s
docker start a3-app-2                                      # B comes back
docker logs a3-envoy-1 2>&1 | grep health_checker_type     # envoy's eject / add-back events (json)
```

The same health events are in Kibana: `health_checker_type:*` (fields `cluster_name`, `host.socket_address.address`, `eject_unhealthy_event.failure_type`, `add_healthy_event.first_check`).

If Envoy itself stops, both interfaces fail even though the replicas are up: `docker stop a3-envoy-1`, then `docker start a3-envoy-1` to recover.

## Notes

- Data is in SQLite in the `a3_ticket-data` volume, shared by all replicas. `docker compose down -v` deletes it (and the logs volume).
- `HTTP_CHAOS=1` / `GRPC_CHAOS=1` turn on the test-only fault injection from A2.
