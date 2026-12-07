# grpc_server.py
# the grpc booking service. in a2 it ran in its own container; in a3 every
# replica must offer BOTH http and grpc, so main.py starts this grpc server
# inside the same process as the http app (see start_grpc_server below).
# it still calls the SAME booking_logic.py and the SAME sqlite file.
#
# booking_pb2 / booking_pb2_grpc are generated from protos/booking.proto
# (the Dockerfile runs the generation command when the image is built).

import os
import threading
import time
import uuid
from concurrent import futures

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc

import booking_pb2
import booking_pb2_grpc
import booking_logic
import read_delay
from booking_logic import BookingError
from json_logging import get_logger
from metrics import (grpc_server_handled_total, grpc_server_handling_seconds, grpc_server_in_flight,
                     tickets_booked_total, booking_idempotent_replays_total)
from replica import REPLICA_ID

GRPC_PORT = int(os.environ.get("GRPC_PORT", "50051"))
# testing only: when GRPC_CHAOS=1 a client can ask for a slow call by sending
# x-simulate-delay-ms metadata (from a2)
GRPC_CHAOS = os.environ.get("GRPC_CHAOS", "0") == "1"

logger = get_logger("ticket-app.grpc")

# which grpc status to send for each error code from booking_logic
# (the http app maps the same codes to http statuses)
ERROR_STATUS = {
    "INVALID_SEATS": grpc.StatusCode.INVALID_ARGUMENT,
    "INVALID_IDEMPOTENCY_KEY": grpc.StatusCode.INVALID_ARGUMENT,
    "EVENT_NOT_FOUND": grpc.StatusCode.NOT_FOUND,
    "NOT_ENOUGH_SEATS": grpc.StatusCode.FAILED_PRECONDITION,
    "IDEMPOTENCY_KEY_REUSED": grpc.StatusCode.ALREADY_EXISTS,
}

# the request id of the call this thread is handling. the interceptor sets it,
# the handler reads it, so both log the same id. (each grpc call runs on one
# worker thread from start to end, so a thread-local value is safe here)
current_call = threading.local()


def read_request_id(context):
    # trace correlation: envoy (or the client) sends x-request-id as grpc
    # metadata. metadata is grpc's version of http headers.
    for key, value in context.invocation_metadata():
        if key == "x-request-id" and 0 < len(value) <= 100:
            return value
    return str(uuid.uuid4())


# ---- interceptor: like the http middleware, it wraps every grpc call ----
# so metrics and the per-call log line are recorded in one place for all methods

class MetricsInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        handler = continuation(handler_call_details)
        if handler is None or handler.unary_unary is None:
            return handler
        # envoy's health checks are not counted or logged (like /health in the http app)
        if handler_call_details.method.startswith("/grpc.health.v1.Health/"):
            return handler

        # "/booking.v1.BookingService/GetEvent" -> service and method
        parts = handler_call_details.method.split("/")
        service_name = parts[1]
        method_name = parts[2]
        inner = handler.unary_unary

        def wrapper(request, context):
            current_call.request_id = read_request_id(context)
            # new in a3: tell the caller (and envoy's access log) which replica answered
            context.send_initial_metadata((("x-replica", REPLICA_ID),))
            grpc_server_in_flight.labels(service_name, method_name).inc()
            start = time.perf_counter()
            code_name = "OK"
            try:
                response = inner(request, context)
                if context.code() is not None:
                    code_name = context.code().name
                return response
            except Exception:
                # context.abort() raises an exception after setting the status code
                if context.code() is not None:
                    code_name = context.code().name
                else:
                    code_name = "UNKNOWN"
                raise
            finally:
                # the client's deadline ran out while we were still working
                remaining = context.time_remaining()
                if code_name == "OK" and remaining is not None and remaining <= 0:
                    code_name = "DEADLINE_EXCEEDED"
                duration = time.perf_counter() - start
                grpc_server_handling_seconds.labels(service_name, method_name).observe(duration)
                grpc_server_handled_total.labels(service_name, method_name, code_name).inc()
                grpc_server_in_flight.labels(service_name, method_name).dec()
                # new in a3: one log line per call, so kibana can match it to envoy's log line
                logger.info("gRPC call finished", extra={
                    "request_id": current_call.request_id, "api": "grpc",
                    "grpc_method": method_name, "grpc_code": code_name,
                    "duration_ms": round(duration * 1000, 2)})

        return grpc.unary_unary_rpc_method_handler(
            wrapper,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


def get_simulated_delay(context):
    if not GRPC_CHAOS:
        return 0
    for key, value in context.invocation_metadata():
        if key == "x-simulate-delay-ms" and value.isdigit():
            return min(int(value), 5000) / 1000.0
    return 0


class BookingService(booking_pb2_grpc.BookingServiceServicer):

    # new in a3: read-only, used as the load-balancing test traffic
    def GetEvent(self, request, context):
        request_id = current_call.request_id
        try:
            event = booking_logic.get_event(request.event_id)
        except BookingError as e:
            context.set_trailing_metadata((("x-request-id", request_id), ("error-code", e.code)))
            context.abort(ERROR_STATUS[e.code], e.message)
        read_delay.wait()   # part d: 0 unless /chaos/read-delay was set on this replica
        context.set_trailing_metadata((("x-request-id", request_id),))
        return booking_pb2.GetEventResponse(
            event_id=event["event_id"], name=event["name"],
            total_seats=event["total_seats"], seats_left=event["seats_left"])

    def BookTicket(self, request, context):
        request_id = current_call.request_id
        event_id = request.event_id
        seats = request.seats
        # proto3 strings are "" when not set, treat that as "no key"
        idempotency_key = request.idempotency_key
        if idempotency_key == "":
            idempotency_key = None

        delay = get_simulated_delay(context)
        if delay > 0:
            time.sleep(delay)  # the booking still happens, just late

        try:
            result = booking_logic.book_ticket(event_id, seats, idempotency_key)
        except BookingError as e:
            status = ERROR_STATUS[e.code]
            logger.warning(
                "Booking failed: " + e.message,
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "api": "grpc", "grpc_method": "BookTicket", "grpc_code": status.name},
            )
            # send the request id and our error code back to the client as trailing metadata
            context.set_trailing_metadata((("x-request-id", request_id), ("error-code", e.code)))
            context.abort(status, e.message)
        except Exception:
            logger.exception("Unexpected server error",
                             extra={"request_id": request_id, "api": "grpc"})
            context.set_trailing_metadata((("x-request-id", request_id), ("error-code", "INTERNAL_ERROR")))
            context.abort(grpc.StatusCode.INTERNAL, "unexpected server error")

        context.set_trailing_metadata((("x-request-id", request_id),))

        if result["replayed"]:
            booking_idempotent_replays_total.labels(interface="grpc").inc()
            logger.info(
                "Booking repeat detected, returned existing booking",
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "booking_id": result["booking_id"], "api": "grpc",
                       "grpc_method": "BookTicket", "grpc_code": "OK"},
            )
        else:
            tickets_booked_total.labels(event_id=str(event_id), interface="grpc").inc(seats)
            logger.info(
                "Ticket booking successful",
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "booking_id": result["booking_id"], "api": "grpc",
                       "grpc_method": "BookTicket", "grpc_code": "OK"},
            )

        return booking_pb2.BookTicketResponse(
            booking_id=result["booking_id"],
            event_id=result["event_id"],
            event_name=result["event"],
            seats=result["seats"],
            status=result["status"],
            replayed=result["replayed"],
        )


def start_grpc_server():
    # called by main.py when the http app starts. server.start() does not block:
    # grpc handles calls on its own thread pool, next to the http app
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        interceptors=[MetricsInterceptor()],
    )
    booking_pb2_grpc.add_BookingServiceServicer_to_server(BookingService(), server)
    # new in a3 (part d): the standard grpc health service, so envoy can run an
    # active grpc health check against this replica. "" = the whole server.
    health_servicer = health.HealthServicer()
    health_servicer.set("", health_pb2.HealthCheckResponse.SERVING)
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    server.add_insecure_port("0.0.0.0:" + str(GRPC_PORT))
    server.start()
    logger.info("gRPC server started on port " + str(GRPC_PORT))
    return server
