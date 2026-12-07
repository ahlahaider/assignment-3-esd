# grpc_client.py
# calls the grpc booking service through envoy (localhost:10001).
# the generated stub (booking_pb2_grpc.BookingServiceStub) turns a normal
# python function call into a grpc message sent over the network.
#
# examples:
#   python grpc_client.py get  --event-id 1               (read-only, the a3 test operation)
#   python grpc_client.py get  --event-id 99              (fails: NOT_FOUND)
#   python grpc_client.py book --event-id 1 --seats 2     (from a2)
#   python grpc_client.py book --event-id 1 --seats 2 --idempotency-key my-key-1   (run twice: 2nd is replayed)
#
# it prints which replica answered (x-replica, sent by the server) and the
# request id echoed back, so the call can be found in kibana.

import argparse
import uuid

import grpc

import booking_pb2
import booking_pb2_grpc


def call(target, method, request, deadline, request_id):
    # one call; returns a dict with what happened
    channel = grpc.insecure_channel(target)
    stub = booking_pb2_grpc.BookingServiceStub(channel)
    rpc = getattr(stub, method)
    metadata = [("x-request-id", request_id)]
    try:
        response, grpc_call = rpc.with_call(request, timeout=deadline, metadata=metadata)
        headers = dict(grpc_call.initial_metadata() or [])
        trailers = dict(grpc_call.trailing_metadata() or [])
        result = {"ok": True, "status": "OK", "response": response}
    except grpc.RpcError as e:
        headers = dict(e.initial_metadata() or [])
        trailers = dict(e.trailing_metadata() or [])
        result = {"ok": False, "status": e.code().name, "details": e.details(),
                  "error_code": trailers.get("error-code", "-")}
    finally:
        channel.close()
    result["replica"] = headers.get("x-replica", "?")
    result["request_id"] = trailers.get("x-request-id", request_id)
    return result


def main():
    parser = argparse.ArgumentParser(description="grpc booking client")
    parser.add_argument("method", choices=["get", "book"])
    parser.add_argument("--target", default="localhost:10001", help="envoy grpc listener host:port")
    parser.add_argument("--event-id", type=int, required=True)
    parser.add_argument("--seats", type=int, default=1)
    parser.add_argument("--idempotency-key", default=None)
    parser.add_argument("--deadline", type=float, default=2.0, help="seconds before giving up")
    parser.add_argument("--request-id", default=None, help="trace id (a new one is made if not given)")
    args = parser.parse_args()

    request_id = args.request_id or str(uuid.uuid4())
    if args.method == "get":
        method = "GetEvent"
        request = booking_pb2.GetEventRequest(event_id=args.event_id)
    else:
        method = "BookTicket"
        key = args.idempotency_key or str(uuid.uuid4())
        print("idempotency_key=" + key)
        request = booking_pb2.BookTicketRequest(event_id=args.event_id, seats=args.seats,
                                                idempotency_key=key)

    print("calling " + method + " via " + args.target + "  request_id=" + request_id)
    result = call(args.target, method, request, args.deadline, request_id)

    print("grpc status: " + result["status"] + "   answered by replica: " + result["replica"])
    if result["ok"]:
        print(str(result["response"]).strip().replace("\n", "  "))
    else:
        print("details: " + str(result["details"]) + "   error-code: " + result["error_code"])
    print("request_id echoed by server: " + result["request_id"])


if __name__ == "__main__":
    main()
