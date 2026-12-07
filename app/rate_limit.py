# rate_limit.py
# a simple "sliding window" rate limiter that lives in memory.
#
# idea: for each client we remember the times of their recent requests.
# if they already made `limit` requests in the last `window_seconds`,
# the next one is rejected, and we tell them how many seconds until
# their oldest request "falls out" of the window (that is Retry-After).
#
# it is single-instance only: if we ran 2 copies of the app, each copy
# would have its own memory and its own count.

import math
import threading
import time
from collections import deque


class SlidingWindowRateLimiter:
    def __init__(self, limit, window_seconds):
        self.limit = limit
        self.window_seconds = window_seconds
        self.requests = {}             # client -> deque of request times
        self.lock = threading.Lock()   # fastapi runs handlers in threads

    def check(self, client):
        # returns (allowed, remaining, retry_after_seconds)
        now = time.monotonic()
        with self.lock:
            if client not in self.requests:
                self.requests[client] = deque()
            times = self.requests[client]

            # forget requests that are older than the window
            while len(times) > 0 and times[0] <= now - self.window_seconds:
                times.popleft()

            if len(times) >= self.limit:
                retry_after = math.ceil(times[0] + self.window_seconds - now)
                if retry_after < 1:
                    retry_after = 1
                return False, 0, retry_after

            times.append(now)
            remaining = self.limit - len(times)
            return True, remaining, 0

    def reset(self):
        with self.lock:
            self.requests = {}
