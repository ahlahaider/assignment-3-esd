# metrics.py
# every prometheus metric of the app, in one place.
#
# in a2 the http app and the grpc service were two processes, each with its own
# metrics. in a3 one process runs both, so the metrics live here and both
# main.py (http) and grpc_server.py (grpc) import them.
#
# there is NO replica label here: prometheus adds replica="A"/"B"/"C" itself
# when it scrapes each container (see telemetry/prometheus/prometheus.yml).
# all labels are bounded: no user, request or trace ids.

from prometheus_client import Counter, Gauge, Histogram, Summary

# same buckets for http and grpc (1ms to 5s), so their p50/p95 are comparable
DURATION_BUCKETS = [0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0]

# ---- http ----

http_requests_total = Counter(
    "http_requests_total",
    "total number of http requests",
    ["method", "path", "status"],
)

http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "how long each request took, in seconds (measured in the server)",
    ["method", "path"],
    buckets=DURATION_BUCKETS,
)

# new in a3: http requests being handled right now (grpc already had this in a2)
http_requests_in_flight = Gauge(
    "http_requests_in_flight",
    "http requests being handled right now",
)

http_rate_limited_total = Counter(
    "http_rate_limited_total",
    "requests rejected with 429 by the rate limiter",
    ["path"],
)

# ---- grpc ----

grpc_server_handled_total = Counter(
    "grpc_server_handled_total",
    "grpc calls finished on the server, by method and grpc status code",
    ["grpc_service", "grpc_method", "grpc_code"],
)

grpc_server_handling_seconds = Histogram(
    "grpc_server_handling_seconds",
    "time the server spent handling a grpc call, in seconds",
    ["grpc_service", "grpc_method"],
    buckets=DURATION_BUCKETS,
)

grpc_server_in_flight = Gauge(
    "grpc_server_in_flight",
    "grpc calls being handled right now",
    ["grpc_service", "grpc_method"],
)

# ---- business (shared by both interfaces) ----

tickets_booked_total = Counter(
    "tickets_booked_total",
    "total number of tickets booked",
    ["event_id", "interface"],
)

bookings_cancelled_total = Counter(
    "bookings_cancelled_total",
    "total number of bookings cancelled",
)

booking_idempotent_replays_total = Counter(
    "booking_idempotent_replays_total",
    "booking requests that repeated an earlier idempotency key (no new seats booked)",
    ["interface"],
)

# read from the shared database at each scrape, so all replicas report the
# same value (use max, not sum, across replicas)
seats_currently_booked = Gauge(
    "seats_currently_booked",
    "total seats currently booked across all events",
)

booking_processing_seconds = Summary(
    "booking_processing_seconds",
    "time taken to process a booking request",
)
