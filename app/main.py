# main.py
# the http app (fastapi) from a2. new in a3:
#   - the same process also starts the grpc server (grpc_server.py), so every
#     replica offers both http (port 8000) and grpc (port 50051)
#   - every response and log line says which replica (A/B/C) handled it
#   - one log line per request, so kibana can match it to envoy's log line
#   - an in-flight gauge for http requests
#   - the rate limiter uses the client ip from X-Forwarded-For (set by envoy)

import os
import time
import threading
import uuid
from typing import List, Optional

from fastapi import FastAPI, APIRouter, Request, Header, Depends
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response, JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException
from prometheus_client import generate_latest, CONTENT_TYPE_LATEST

import db
import booking_logic
import read_delay
from booking_logic import BookingError
from json_logging import get_logger
from rate_limit import SlidingWindowRateLimiter
from replica import REPLICA_ID
from grpc_server import start_grpc_server
from metrics import (http_requests_total, http_request_duration_seconds, http_requests_in_flight,
                     http_rate_limited_total, tickets_booked_total, bookings_cancelled_total,
                     booking_idempotent_replays_total, seats_currently_booked,
                     booking_processing_seconds)

app = FastAPI(
    title="ticket booking app",
    version="3.0.0",
    description="event ticket booking api (esd assignment 3). every error uses the same "
                "format: {\"error\": {\"code\", \"message\", \"request_id\"}}.",
)

logger = get_logger("ticket-app.http")

# ---- chaos (testing only) ----
# the /chaos/* endpoints only work when HTTP_CHAOS=1 (set in docker-compose.yml).
# otherwise they answer 404. "fail the next 2 booking requests" or "make the next 1 slow"
HTTP_CHAOS = os.environ.get("HTTP_CHAOS", "0") == "1"
chaos_fail_next = 0
chaos_slow_next = 0
chaos_slow_seconds = 3.0
chaos_lock = threading.Lock()

# ---- rate limit: booking endpoint only ----
# 20 booking requests per 60 seconds, per client ip address.
# the counts are kept in memory, so EACH replica has its own counts (see README)
RATE_LIMIT_REQUESTS = int(os.environ.get("RATE_LIMIT_REQUESTS", "20"))
RATE_LIMIT_WINDOW = int(os.environ.get("RATE_LIMIT_WINDOW", "60"))
booking_limiter = SlidingWindowRateLimiter(RATE_LIMIT_REQUESTS, RATE_LIMIT_WINDOW)

# which http status to send for each error code from booking_logic
ERROR_STATUS = {
    "INVALID_SEATS": 400,
    "INVALID_IDEMPOTENCY_KEY": 400,
    "EVENT_NOT_FOUND": 404,
    "BOOKING_NOT_FOUND": 404,
    "NOT_ENOUGH_SEATS": 409,
    "ALREADY_CANCELLED": 409,
    "IDEMPOTENCY_KEY_REUSED": 409,
}

# don't count or log prometheus scrapes and envoy health checks
QUIET_PATHS = ["/metrics", "/health"]

grpc_server = None


@app.on_event("startup")
def startup():
    global grpc_server
    db.init_db()   # create the tables (if missing)
    grpc_server = start_grpc_server()
    logger.info("Replica " + REPLICA_ID + " started: http on port 8000, grpc on port 50051")


@app.on_event("shutdown")
def shutdown():
    if grpc_server is not None:
        grpc_server.stop(grace=2)


# this middleware runs around every single request: it records the metrics,
# gives every request a request_id, and writes one log line per request.
# the request_id comes from the X-Request-ID header (envoy always sets one,
# and keeps the caller's id if the caller sent one), otherwise we make a new one.
@app.middleware("http")
async def track_requests(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID")
    if not request_id or len(request_id) > 100:
        request_id = str(uuid.uuid4())
    request.state.request_id = request_id
    quiet = request.url.path in QUIET_PATHS

    if not quiet:
        http_requests_in_flight.inc()
    start_time = time.time()
    try:
        response = await call_next(request)
    except Exception:
        # a bug we did not expect: still answer in our error format and count it
        logger.exception("Unexpected server error", extra={"request_id": request_id})
        response = JSONResponse(status_code=500, content={"error": {
            "code": "INTERNAL_ERROR", "message": "unexpected server error", "request_id": request_id}})
    finally:
        if not quiet:
            http_requests_in_flight.dec()
    duration = time.time() - start_time

    response.headers["X-Request-ID"] = request_id
    # new in a3: which replica answered. envoy writes this into its access log
    response.headers["X-Replica"] = REPLICA_ID

    if quiet:
        return response

    # use the route template (e.g. /events/{event_id}) instead of the real url
    # (e.g. /events/7), so the number of label values stays small
    route = request.scope.get("route")
    if route is not None:
        path = route.path
    else:
        path = "unmatched"  # 404s for unknown urls all share one label
    http_requests_total.labels(method=request.method, path=path, status=response.status_code).inc()
    http_request_duration_seconds.labels(method=request.method, path=path).observe(duration)

    logger.info("HTTP request finished", extra={
        "request_id": request_id, "api": "http", "method": request.method,
        "path": request.url.path, "status": response.status_code,
        "duration_ms": round(duration * 1000, 2)})
    return response


# ---- one error format for every error ----
# {"error": {"code": "NOT_ENOUGH_SEATS", "message": "not enough seats left", "request_id": "..."}}

def error_response(request, status_code, code, message, details=None, headers=None):
    body = {"error": {"code": code, "message": message, "request_id": request.state.request_id}}
    if details is not None:
        body["error"]["details"] = details
    return JSONResponse(status_code=status_code, content=body, headers=headers)


class RateLimited(Exception):
    def __init__(self, retry_after):
        self.retry_after = retry_after


class ChaosFailure(Exception):
    pass


@app.exception_handler(BookingError)
def handle_booking_error(request: Request, e: BookingError):
    return error_response(request, ERROR_STATUS[e.code], e.code, e.message)


@app.exception_handler(RateLimited)
def handle_rate_limited(request: Request, e: RateLimited):
    headers = {
        "Retry-After": str(e.retry_after),
        "X-RateLimit-Limit": str(RATE_LIMIT_REQUESTS),
        "X-RateLimit-Remaining": "0",
    }
    return error_response(request, 429, "RATE_LIMITED",
                          "too many booking requests, try again in " + str(e.retry_after) + " seconds",
                          headers=headers)


@app.exception_handler(ChaosFailure)
def handle_chaos_failure(request: Request, e: ChaosFailure):
    return error_response(request, 503, "SERVICE_UNAVAILABLE",
                          "booking service is temporarily unavailable (simulated failure)")


# bad input that fastapi/pydantic catches (wrong type, missing field, seats = 50, ...)
@app.exception_handler(RequestValidationError)
def handle_validation_error(request: Request, e: RequestValidationError):
    details = []
    for err in e.errors():
        field = ".".join(str(part) for part in err["loc"])
        details.append({"field": field, "problem": err["msg"]})
    logger.warning("Request rejected: invalid input", extra={"request_id": request.state.request_id})
    return error_response(request, 422, "VALIDATION_ERROR", "request input is invalid", details)


# unknown url (404) or wrong method (405) also use our format instead of {"detail": ...}
@app.exception_handler(StarletteHTTPException)
def handle_http_error(request: Request, e: StarletteHTTPException):
    if e.status_code == 404:
        code = "NOT_FOUND"
    elif e.status_code == 405:
        code = "METHOD_NOT_ALLOWED"
    else:
        code = "HTTP_ERROR"
    return error_response(request, e.status_code, code, str(e.detail))


# ---- request and response models (these also become the openapi spec) ----

class BookingRequest(BaseModel):
    seats: int = Field(ge=1, le=booking_logic.MAX_SEATS_PER_BOOKING,
                       description="number of seats to book (1-10)", examples=[2])


class EventSummary(BaseModel):
    event_id: int
    name: str
    seats_left: int


class EventDetail(BaseModel):
    event_id: int
    name: str
    total_seats: int
    seats_left: int


class BookingCreated(BaseModel):
    booking_id: int
    event_id: int
    event: str
    seats: int
    status: str
    replayed: bool = Field(description="true if this was a repeat of an earlier idempotency key")


class BookingInfo(BaseModel):
    booking_id: int
    event_id: int
    seats: int
    status: str


class ErrorDetail(BaseModel):
    code: str = Field(examples=["NOT_ENOUGH_SEATS"])
    message: str = Field(examples=["not enough seats left"])
    request_id: str
    details: Optional[List[dict]] = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


def err(description):
    return {"model": ErrorResponse, "description": description}


# ---- dependency: runs before the booking handler ----

def client_ip(request: Request):
    # behind envoy, the tcp connection comes from envoy, so request.client.host
    # would be envoy's ip and ALL clients would share one limit. envoy adds the
    # address it saw to the END of X-Forwarded-For, so we use the last entry
    # (earlier entries are written by the client and could be faked).
    forwarded = request.headers.get("X-Forwarded-For")
    if forwarded:
        return forwarded.split(",")[-1].strip()
    if request.client:
        return request.client.host
    return "unknown"


def check_booking_rate_limit(request: Request):
    allowed, remaining, retry_after = booking_limiter.check(client_ip(request))
    if not allowed:
        http_rate_limited_total.labels(path="/events/{event_id}/bookings").inc()
        logger.warning("Request rejected: rate limited",
                       extra={"request_id": request.state.request_id})
        raise RateLimited(retry_after)
    request.state.rate_remaining = remaining


# ---- endpoints ----

@app.get("/metrics", tags=["monitoring"])
def metrics():
    # read the real number from the database right before prometheus collects it
    seats_currently_booked.set(booking_logic.total_booked_seats())
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health", tags=["monitoring"])
def health():
    return {"status": "ok", "replica": REPLICA_ID}


@app.get("/events", tags=["events"], response_model=List[EventSummary])
def list_events():
    return booking_logic.list_events()


# the http test operation for a3 (read-only)
@app.get("/events/{event_id}", tags=["events"], response_model=EventDetail,
         responses={404: err("event not found")})
def get_event(event_id: int):
    event = booking_logic.get_event(event_id)
    read_delay.wait()   # part d: 0 unless /chaos/read-delay was set on this replica
    return event


@app.post(
    "/events/{event_id}/bookings",
    tags=["bookings"],
    status_code=201,
    response_model=BookingCreated,
    summary="Book seats for an event",
    description="Send an Idempotency-Key header so retries are safe: the same key "
                "always returns the same booking and never books seats twice, "
                "whichever replica handles the retry. "
                "Rate limit: " + str(RATE_LIMIT_REQUESTS) + " requests per " +
                str(RATE_LIMIT_WINDOW) + " seconds per client ip, per replica.",
    responses={
        200: {"model": BookingCreated, "description": "repeat of an earlier Idempotency-Key, nothing new booked"},
        400: err("invalid seats or idempotency key"),
        404: err("event not found"),
        409: err("not enough seats left, or idempotency key reused for a different booking"),
        422: err("request body is invalid (missing seats, wrong type, out of range)"),
        429: err("rate limited, see the Retry-After header"),
        503: err("temporarily unavailable (simulated failure), safe to retry with the same key"),
    },
)
@booking_processing_seconds.time()
def create_booking(
    request: Request,
    response: Response,
    event_id: int,
    body: BookingRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key", max_length=100,
                                            description="unique id for this booking attempt, reuse it on retries"),
    _limit: None = Depends(check_booking_rate_limit),
):
    global chaos_fail_next, chaos_slow_next
    request_id = request.state.request_id
    seats = body.seats

    # chaos injection (a2): exact number of failing / slow requests
    fail_now = False
    slow_now = False
    with chaos_lock:
        if chaos_fail_next > 0:
            chaos_fail_next -= 1
            fail_now = True
        elif chaos_slow_next > 0:
            chaos_slow_next -= 1
            slow_now = True
    if fail_now:
        logger.warning("Booking failed: simulated failure (chaos)",
                       extra={"event_id": event_id, "seats": seats, "request_id": request_id})
        raise ChaosFailure()
    if slow_now:
        time.sleep(chaos_slow_seconds)  # the booking still happens, just late

    try:
        result = booking_logic.book_ticket(event_id, seats, idempotency_key)
    except BookingError as e:
        logger.warning(
            "Booking failed: " + e.message,
            extra={"event_id": event_id, "seats": seats, "request_id": request_id, "api": "http"},
        )
        raise  # the BookingError handler above turns it into our error format

    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_REQUESTS)
    response.headers["X-RateLimit-Remaining"] = str(request.state.rate_remaining)
    response.headers["Location"] = "/bookings/" + str(result["booking_id"])

    if result["replayed"]:
        # safe repeat: same booking as before, nothing new booked, so 200 not 201
        booking_idempotent_replays_total.labels(interface="http").inc()
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
        logger.info(
            "Booking repeat detected, returned existing booking",
            extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                   "booking_id": result["booking_id"], "api": "http"},
        )
        return result

    tickets_booked_total.labels(event_id=str(event_id), interface="http").inc(seats)
    logger.info(
        "Ticket booking successful",
        extra={"event_id": event_id, "seats": seats, "request_id": request_id,
               "booking_id": result["booking_id"], "api": "http"},
    )
    return result


@app.get("/bookings/{booking_id}", tags=["bookings"], response_model=BookingInfo,
         responses={404: err("booking not found")})
def get_booking(booking_id: int):
    return booking_logic.get_booking(booking_id)


@app.post("/bookings/{booking_id}/cancel", tags=["bookings"], response_model=BookingInfo,
          summary="Cancel a booking (gives the seats back)",
          responses={404: err("booking not found"), 409: err("booking is already cancelled")})
def cancel_booking(request: Request, booking_id: int):
    request_id = request.state.request_id

    try:
        result = booking_logic.cancel_booking(booking_id)
    except BookingError as e:
        logger.warning("Cancel failed: " + e.message,
                       extra={"request_id": request_id, "booking_id": booking_id})
        raise

    bookings_cancelled_total.inc()
    logger.info(
        "Booking cancelled",
        extra={"event_id": result["event_id"], "seats": result["seats"], "request_id": request_id,
               "booking_id": booking_id},
    )
    return result


# ---- chaos endpoints: for tests only ----
# note: this state is in memory, so a chaos call only changes the replica that receives it

def require_chaos():
    # turned off: behave as if the endpoint does not exist (our 404 error format)
    if not HTTP_CHAOS:
        raise StarletteHTTPException(status_code=404, detail="Not Found")


chaos_router = APIRouter(prefix="/chaos", tags=["chaos (testing only)"],
                         dependencies=[Depends(require_chaos)])


@chaos_router.post("/inject", summary="Make the next N booking requests fail (503) or be slow")
def inject(fail_next: int = 0, slow_next: int = 0, slow_seconds: float = 3.0):
    global chaos_fail_next, chaos_slow_next, chaos_slow_seconds
    with chaos_lock:
        chaos_fail_next = fail_next
        chaos_slow_next = slow_next
        chaos_slow_seconds = slow_seconds
    return {"replica": REPLICA_ID, "fail_next": fail_next, "slow_next": slow_next,
            "slow_seconds": slow_seconds}


@chaos_router.post("/read-delay", summary="Part D: add a fixed delay (ms) to GET /events/{id} and gRPC GetEvent "
                                          "on this replica (0 = off)")
def set_read_delay(ms: int = 0):
    ms = max(0, min(ms, 5000))
    read_delay.delay_seconds = ms / 1000.0
    logger.warning("Read delay set to " + str(ms) + " ms (chaos)")
    return {"replica": REPLICA_ID, "read_delay_ms": ms}


@chaos_router.post("/reset-rate-limit")
def reset_rate_limit():
    booking_limiter.reset()
    return {"replica": REPLICA_ID, "rate_limit": "reset"}


app.include_router(chaos_router)
