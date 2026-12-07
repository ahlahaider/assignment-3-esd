#!/usr/bin/env bash
# part d: give ONE replica a fixed extra delay on the read-only test operations
# (http GET /events/{id} and grpc GetEvent). the call goes straight to that
# container (docker exec), not through envoy, so only that replica changes.
#
#   scripts/set_read_delay.sh a3-app-2 100     # B: +100 ms
#   scripts/set_read_delay.sh a3-app-2 0       # B: back to normal
set -e
CONTAINER=${1:?container, e.g. a3-app-2}
MS=${2:?delay in ms, 0 = off}
docker exec "$CONTAINER" python -c "
import urllib.request
req = urllib.request.Request('http://localhost:8000/chaos/read-delay?ms=$MS', method='POST')
print(urllib.request.urlopen(req).read().decode())"
