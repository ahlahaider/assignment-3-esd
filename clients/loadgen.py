# loadgen.py
# fixed-rate ("open loop") test client for parts b, c and d.
#
# it starts a new request every 1/rate seconds, WITHOUT waiting for earlier
# answers. so if a replica gets slow, requests pile up (more in flight)
# instead of the client quietly slowing down. this is what the brief asks for.
#
#   http: GET /events/{event_id}             through envoy (localhost:10000)
#   grpc: BookingService/GetEvent             through envoy (localhost:10001),
#         all calls over ONE grpc channel (one connection to envoy)
#
# no retries (httpx does not retry, grpc retries are switched off) and no
# circuit breaker: every failure is counted as a failure.
#
# examples:
#   python loadgen.py --label b-baseline                    (both interfaces, 50 req/s each, 60 s)
#   python loadgen.py --label test --interface http --rate 20 --duration 10
#
# results are printed and saved to report/evidence/runs/<label>.json

import argparse
import asyncio
import json
import os
import time
from collections import Counter
from datetime import datetime, timezone

import grpc
import httpx

import booking_pb2
import booking_pb2_grpc

HTTP_URL = "http://localhost:10000"
GRPC_TARGET = "localhost:10001"
TIMEOUT_SECONDS = 2.0
RUNS_DIR = os.path.join(os.path.dirname(__file__), "..", "report", "evidence", "runs")


class Results:
    def __init__(self):
        self.sent = 0
        self.ok = 0
        self.failed = 0
        self.latencies_ms = []      # successful requests only
        self.statuses = Counter()   # "200", "503", "UNAVAILABLE", "timeout", ...
        self.replicas = Counter()   # which replica answered (x-replica header)
        # per second of the run: answers per replica and failures (used in part d's
        # failure test to see when errors start and stop and when B is back)
        self.timeline = {}

    def record(self, ok, status, replica, latency_ms, second):
        per_second = self.timeline.setdefault(second, Counter())
        per_second[replica if ok else "failed"] += 1
        self.statuses[status] += 1
        self.replicas[replica] += 1
        if ok:
            self.ok += 1
            self.latencies_ms.append(latency_ms)
        else:
            self.failed += 1


def percentile(values, p):
    # nearest-rank percentile, e.g. p=95 -> the value 95% of requests were faster than
    if not values:
        return None
    values = sorted(values)
    index = max(0, int(round(p / 100 * len(values))) - 1)
    return round(values[index], 2)


async def one_http_call(client, url, request_id, second, results):
    start = time.perf_counter()
    try:
        r = await client.get(url, headers={"X-Request-ID": request_id})
        latency = (time.perf_counter() - start) * 1000
        results.record(r.status_code == 200, str(r.status_code), r.headers.get("x-replica", "none"), latency, second)
    except httpx.TimeoutException:
        results.record(False, "timeout", "none", 0, second)
    except httpx.HTTPError as e:
        results.record(False, type(e).__name__, "none", 0, second)


async def one_grpc_call(stub, event_id, request_id, second, results):
    start = time.perf_counter()
    call = stub.GetEvent(booking_pb2.GetEventRequest(event_id=event_id),
                         timeout=TIMEOUT_SECONDS, metadata=(("x-request-id", request_id),))
    try:
        await call
        latency = (time.perf_counter() - start) * 1000
        headers = dict(await call.initial_metadata() or [])
        results.record(True, "OK", headers.get("x-replica", "none"), latency, second)
    except grpc.aio.AioRpcError as e:
        headers = dict(e.initial_metadata() or [])
        results.record(False, e.code().name, headers.get("x-replica", "none"), 0, second)


async def send_at_fixed_rate(make_call, rate, duration, results):
    # request i is started at time start + i/rate, whether or not earlier ones finished
    total = int(rate * duration)
    loop = asyncio.get_running_loop()
    start = loop.time()
    tasks = []
    for i in range(total):
        wait = start + i / rate - loop.time()
        if wait > 0:
            await asyncio.sleep(wait)
        tasks.append(asyncio.create_task(make_call(i)))
        results.sent += 1
    send_seconds = loop.time() - start
    await asyncio.gather(*tasks)   # now wait for the last answers
    return send_seconds


async def run_http(args, run_id, results):
    url = HTTP_URL + "/events/" + str(args.event_id)
    limits = httpx.Limits(max_connections=200, max_keepalive_connections=200)
    async with httpx.AsyncClient(timeout=TIMEOUT_SECONDS, limits=limits) as client:
        return await send_at_fixed_rate(
            lambda i: one_http_call(client, url, run_id + "-http-" + str(i), int(i / args.rate), results),
            args.rate, args.duration, results)


async def run_grpc(args, run_id, results):
    # one channel = one http/2 connection to envoy for every call
    async with grpc.aio.insecure_channel(GRPC_TARGET, options=[("grpc.enable_retries", 0)]) as channel:
        stub = booking_pb2_grpc.BookingServiceStub(channel)
        await channel.channel_ready()
        return await send_at_fixed_rate(
            lambda i: one_grpc_call(stub, args.event_id, run_id + "-grpc-" + str(i), int(i / args.rate), results),
            args.rate, args.duration, results)


def summary(interface, args, results, send_seconds):
    total_answered = sum(results.replicas.values())
    shares = {}
    for replica in sorted(results.replicas):
        shares[replica] = round(100 * results.replicas[replica] / total_answered, 1)
    failed_seconds = [sec for sec, counts in results.timeline.items() if counts["failed"] > 0]
    return {
        "interface": interface,
        "target_rps": args.rate,
        "actual_rps": round(results.sent / send_seconds, 1),
        "duration_s": args.duration,
        "sent": results.sent,
        "successes": results.ok,
        "failures": results.failed,
        "error_rate_pct": round(100 * results.failed / results.sent, 2),
        "client_p50_ms": percentile(results.latencies_ms, 50),
        "client_p95_ms": percentile(results.latencies_ms, 95),
        "statuses": dict(results.statuses),
        "answered_by_replica": dict(results.replicas),
        "share_by_replica_pct": shares,
        # seconds since the start of the run (request start time) with at least one failure
        "first_failure_s": min(failed_seconds) if failed_seconds else None,
        "last_failure_s": max(failed_seconds) if failed_seconds else None,
        "per_second": {str(sec): dict(results.timeline[sec]) for sec in sorted(results.timeline)},
    }


async def main():
    parser = argparse.ArgumentParser(description="fixed-rate load test through envoy")
    parser.add_argument("--label", required=True, help="name of this run, e.g. b-baseline")
    parser.add_argument("--interface", choices=["http", "grpc", "both"], default="both")
    parser.add_argument("--rate", type=float, default=50, help="requests per second, per interface")
    parser.add_argument("--duration", type=float, default=60, help="seconds")
    parser.add_argument("--event-id", type=int, default=1)
    args = parser.parse_args()

    run_id = args.label + "-" + datetime.now().strftime("%H%M%S")
    started = datetime.now(timezone.utc)
    print("run " + run_id + ": " + args.interface + ", " + str(args.rate) + " req/s per interface for "
          + str(args.duration) + " s, timeout " + str(TIMEOUT_SECONDS) + " s, no retries")

    jobs = {}
    if args.interface in ("http", "both"):
        jobs["http"] = (Results(), run_http)
    if args.interface in ("grpc", "both"):
        jobs["grpc"] = (Results(), run_grpc)
    # http and grpc run at the same time, each at the full rate
    send_times = await asyncio.gather(*[fn(args, run_id, res) for res, fn in jobs.values()])
    finished = datetime.now(timezone.utc)

    report = {"run_id": run_id, "label": args.label,
              "start_utc": started.isoformat(timespec="milliseconds"),
              "end_utc": finished.isoformat(timespec="milliseconds"),
              "results": []}
    for (interface, (res, _)), send_seconds in zip(jobs.items(), send_times):
        report["results"].append(summary(interface, args, res, send_seconds))

    print("time (utc): " + report["start_utc"] + " -> " + report["end_utc"])
    for r in report["results"]:
        print("\n[" + r["interface"].upper() + "]  target " + str(r["target_rps"]) + " req/s, actual "
              + str(r["actual_rps"]) + " req/s")
        print("  sent " + str(r["sent"]) + "   successes " + str(r["successes"]) + "   failures "
              + str(r["failures"]) + "   error rate " + str(r["error_rate_pct"]) + "%")
        print("  client p50 " + str(r["client_p50_ms"]) + " ms   client p95 " + str(r["client_p95_ms"]) + " ms")
        print("  statuses: " + str(r["statuses"]))
        print("  answered by replica: " + str(r["answered_by_replica"])
              + "   share %: " + str(r["share_by_replica_pct"]))
        if r["failures"]:
            print("  failures between second " + str(r["first_failure_s"]) + " and "
                  + str(r["last_failure_s"]) + " of the run")

    os.makedirs(RUNS_DIR, exist_ok=True)
    path = os.path.join(RUNS_DIR, args.label + ".json")
    with open(path, "w") as f:
        json.dump(report, f, indent=2)
    print("\nsaved " + os.path.normpath(path))


if __name__ == "__main__":
    asyncio.run(main())
