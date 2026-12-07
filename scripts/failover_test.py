# failover_test.py  (part d, experiment 3: failure and recovery)
# stops replica B in the middle of a load test, starts it again, and records
# what envoy and the client saw, on one timeline.
#
#   ENVOY_CONFIG=health-check docker compose up -d --force-recreate envoy
#   python scripts/failover_test.py                  (from the repo root)
#
# plan (seconds after the load test starts):
#    0  loadgen starts: same workload as always (http + grpc, 50 req/s each, 60 s)
#   15  docker stop a3-app-2   (B goes down)
#   35  docker start a3-app-2  (B comes back)
#   60  loadgen ends
# while it runs, envoy's /clusters page is read every 0.25 s to see when envoy
# marks B unhealthy / healthy. envoy's own health-check events (from its log)
# and the client's per-second failures are added to the timeline afterwards.
#
# output: report/evidence/d3-failover-timeline.txt  (+ runs/d3-failover.json from loadgen)

import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")
LABEL = "d3-failover"
STOP_AT = 15
START_AT = 35
B = "a3-app-2"

events = []          # (unix time, text)
b_addresses = set()  # every ip:port envoy used for B (B may get a new ip after a restart)


def note(text, when=None):
    when = when or time.time()
    events.append((when, text))
    print(datetime.fromtimestamp(when).strftime("%H:%M:%S.%f")[:-3], text, flush=True)


def b_in_envoy():
    # B's entries on envoy's /clusters page: {cluster: "ip:port health_flags"}
    lines = urllib.request.urlopen("http://localhost:9901/clusters", timeout=1).read().decode().splitlines()
    names, flags = {}, {}
    for line in lines:
        parts = line.split("::")      # cluster::ip:port::field::value
        if len(parts) == 4 and parts[2] == "hostname":
            names[(parts[0], parts[1])] = parts[3]
        if len(parts) == 4 and parts[2] == "health_flags":
            flags[(parts[0], parts[1])] = parts[3]
    state = {}
    for (cluster, address), name in names.items():
        if name == B:
            b_addresses.add(address)
            state.setdefault(cluster, []).append(address + " " + flags.get((cluster, address), "?"))
    return {cluster: ", ".join(sorted(entries)) for cluster, entries in state.items()}


def watch_envoy(stop):
    last = {}
    while not stop.is_set():
        try:
            state = b_in_envoy()
        except OSError:
            state = {}
        for cluster in ("http_replicas", "grpc_replicas"):
            now = state.get(cluster, "not in envoy's host list")
            if last.get(cluster) != now:
                note("envoy /clusters  %s: B = %s" % (cluster, now))
                last[cluster] = now
        time.sleep(0.25)


def wait_until(t):
    time.sleep(max(0, t - time.time()))


def envoy_health_events(since, started):
    # envoy writes one json line per health-check event (see envoy-health-check.yaml)
    logs = subprocess.run(["docker", "logs", "--since", since, "a3-envoy-1"],
                          capture_output=True, text=True).stdout.splitlines()
    for line in logs:
        if '"health_checker_type"' not in line:
            continue
        e = json.loads(line)
        address = "%s:%s" % (e["host"]["socket_address"]["address"], e["host"]["socket_address"]["port_value"])
        if address not in b_addresses:
            continue
        kind = [k for k in e if k.endswith("_event")][0]
        when = datetime.fromisoformat(e["timestamp"].replace("Z", "+00:00")).timestamp()
        if when < started:   # envoy's own startup checks, before the test
            continue
        events.append((when, "envoy health event  %s: B %s %s %s" % (e["cluster_name"], address, kind, json.dumps(e[kind]))))


def b_started_at(since):
    # the replica logs "Replica B started" when http and grpc are both up
    logs = subprocess.run(["docker", "logs", "--since", since, B], capture_output=True, text=True)
    for line in (logs.stdout + logs.stderr).splitlines():
        if "Replica B started" in line:
            when = datetime.fromisoformat(json.loads(line)["time"]).timestamp()
            events.append((when, "B's log: 'Replica B started' (http + grpc ready again)"))


def client_view():
    run = json.load(open(os.path.join(ROOT, "report", "evidence", "runs", LABEL + ".json")))
    start = datetime.fromisoformat(run["start_utc"]).timestamp()
    lines = []
    for r in run["results"]:
        name = r["interface"]
        seconds = sorted(int(s) for s in r["per_second"])
        failed = [s for s in seconds if r["per_second"][str(s)].get("failed")]
        if failed:
            events.append((start + failed[0], "client %s: first second with failures (%d failed in that second)"
                           % (name, r["per_second"][str(failed[0])]["failed"])))
            events.append((start + failed[-1] + 1, "client %s: end of last second with failures" % name))
        # first second after the restart in which B answered again
        b_back = [s for s in seconds if start + s > start + START_AT and r["per_second"][str(s)].get("B")]
        if b_back:
            events.append((start + b_back[0], "client %s: B answers again" % name))
        lines.append("%s: sent %d, failed %d (%s%%), statuses %s, answered by %s, client p95 %s ms"
                     % (name, r["sent"], r["failures"], r["error_rate_pct"], r["statuses"],
                        dict(sorted(r["answered_by_replica"].items())), r["client_p95_ms"]))
        lines.append("  per second (second: answers per replica / failed):")
        for s in seconds:
            counts = r["per_second"][str(s)]
            lines.append("    %2d  %s" % (s, "  ".join("%s=%d" % (k, counts[k]) for k in sorted(counts))))
    return run, lines


def main():
    stop = threading.Event()
    watcher = threading.Thread(target=watch_envoy, args=(stop,))
    watcher.start()
    since = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    loadgen = subprocess.Popen([sys.executable, "loadgen.py", "--label", LABEL],
                               cwd=os.path.join(ROOT, "clients"), stdout=subprocess.PIPE, text=True)
    t0 = time.time()
    note("loadgen started")

    wait_until(t0 + STOP_AT)
    note("docker stop " + B)
    subprocess.run(["docker", "stop", B], check=True, capture_output=True)
    note("docker stop returned: B's container is stopped")

    wait_until(t0 + START_AT)
    note("docker start " + B)
    subprocess.run(["docker", "start", B], check=True, capture_output=True)
    note("docker start returned: B's container is running (app still starting)")

    loadgen_output = loadgen.communicate()[0]
    time.sleep(1)
    stop.set()
    watcher.join()

    envoy_health_events(since, t0)
    b_started_at(since)
    run, client_lines = client_view()

    stopped = [when for when, text in events if text.startswith("docker stop " + B)][0]
    out = ["Part D experiment 3: stop B at +%ds, start it at +%ds, during run %s" % (STOP_AT, START_AT, run["run_id"]),
           "envoy health checks: interval 2s, timeout 1s, unhealthy_threshold 2, healthy_threshold 2",
           "", "timeline (t = seconds after 'docker stop'; client times are whole seconds of request start)"]
    for when, text in sorted(events):
        out.append("  %s  t=%+7.2f  %s" % (datetime.fromtimestamp(when, timezone.utc).strftime("%H:%M:%S.%f")[:-3],
                                           when - stopped, text))
    out += ["", "== loadgen output ==", loadgen_output.rstrip(), "", "== client per interface =="] + client_lines
    path = os.path.join(ROOT, "report", "evidence", LABEL + "-timeline.txt")
    with open(path, "w") as f:
        f.write("\n".join(out) + "\n")
    print("\n".join(out[:4 + len(events)]))
    print("\nsaved " + os.path.normpath(path))


if __name__ == "__main__":
    main()
