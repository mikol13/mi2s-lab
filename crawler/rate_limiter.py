"""Global limit on requests per second."""
import threading
import time


class RateLimiter:
    def __init__(self, per_second):
        self.interval = 1.0 / per_second if per_second > 0 else 0.0
        self.lock = threading.Lock()
        self.next_time = 0.0

    def wait(self, stop: threading.Event):
        if not self.interval:
            return
        with self.lock:
            now = time.monotonic()
            t = max(now, self.next_time)
            self.next_time = t + self.interval
        if t > now:
            stop.wait(t - now)
