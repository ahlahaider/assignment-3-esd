#!/bin/sh
# check_shared_state.sh  (part a evidence)
# shows which state is shared by all replicas and which is kept per replica.
#   1. idempotency records live in the shared sqlite database: a booking made
#      on A and retried on B with the same Idempotency-Key is NOT booked twice.
#   2. rate-limit counts live in each replica's memory: after A has said 429,
#      B still accepts the same client, because B has its own count.
#
# to choose the replica ourselves, we skip envoy and call each replica directly
# from inside its own container (docker exec). every call pretends to come from
# the same client, 203.0.113.7, in X-Forwarded-For (what envoy would add).
#
# run from the project root:  sh scripts/check_shared_state.sh

KEY="shared-state-$(date +%s)"

# book SEATS=1 on one replica:  book <container> <event_id> <idempotency_key>
book() {
  docker exec "$1" python -c "
import sys, urllib.request, urllib.error
req = urllib.request.Request('http://localhost:8000/events/' + sys.argv[1] + '/bookings', method='POST',
        data=b'{\"seats\": 1}', headers={'Content-Type': 'application/json',
        'X-Forwarded-For': '203.0.113.7', 'Idempotency-Key': sys.argv[2]})
try:
    r = urllib.request.urlopen(req)
    print(r.status, 'replica=' + r.headers['X-Replica'], r.read().decode())
except urllib.error.HTTPError as e:
    print(e.code, 'replica=' + e.headers['X-Replica'], e.read().decode())
" "$2" "$3"
}

reset_limits() {
  for c in a3-app-1 a3-app-2 a3-app-3; do
    docker exec "$c" python -c "import urllib.request;urllib.request.urlopen(urllib.request.Request('http://localhost:8000/chaos/reset-rate-limit', method='POST'))"
  done
}

reset_limits
echo "=== 1. idempotency: book on A, retry the same key on B ==="
echo "A:"; book a3-app-1 1 "$KEY"
echo "B:"; book a3-app-2 1 "$KEY"
echo "-> same booking_id and replayed=true: B found A's booking in the shared database"

reset_limits
echo
echo "=== 2. rate limit (20 per 60s): 21 bookings on A, then 1 on B, same client ==="
for i in $(seq 1 21); do
  printf "A request %2d: " "$i"; book a3-app-1 3 "$KEY-a-$i" | cut -c1-60
done
printf "B request  1: "; book a3-app-2 3 "$KEY-b-1" | cut -c1-60
echo "-> A says 429 but B says 201: each replica counts in its own memory, so with"
echo "   3 replicas behind round robin one client could make up to 3 x 20 bookings per minute"
reset_limits
