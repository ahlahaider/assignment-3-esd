# read_delay.py  (testing only, part d)
# a fixed extra delay for the two read-only test operations:
#   http GET /events/{event_id}  and  grpc GetEvent
# it is set per replica with POST /chaos/read-delay?ms=100 (see main.py), so we
# can make ONE replica (B) slow and see how envoy's load-balancing policy reacts.
# the value is in memory: it only changes the replica that received the call.

import time

delay_seconds = 0.0


def wait():
    if delay_seconds > 0:
        time.sleep(delay_seconds)
