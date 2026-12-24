"""HTTP requests, politeness, robots.txt and connection problems."""
import logging
import time
import urllib.robotparser
from urllib.parse import urlparse

import requests
from requests.adapters import HTTPAdapter

from config import MAX_FAILS_PER_DOMAIN, USER_AGENT
from dns_cache import forget_dns_failures, is_dead_host_error, resolve_uncached

log = logging.getLogger("crawler")


class NetworkMixin:
    @property
    def session(self):
        if not hasattr(self.local, "session"):
            s = requests.Session()
            s.headers["User-Agent"] = USER_AGENT
            adapter = HTTPAdapter(pool_connections=2, pool_maxsize=1)
            s.mount("http://", adapter)
            s.mount("https://", adapter)
            self.local.session = s
        return self.local.session

    # --- politeness ---

    def wait_for(self, domain):
        return max(self.domain_delay, self.crawl_delays.get(domain, 0.0))

    def polite_wait(self, domain):
        with self.lock:
            wait = self.last_visit.get(domain, 0) + self.wait_for(domain) - time.time()
        if wait > 0:
            self.stop.wait(wait)

    def touch(self, domain):
        with self.lock:
            self.last_visit[domain] = time.time()

    # --- failures ---

    def note_fail(self):
        with self.lock:
            self.fail_times.append(time.time())

    def fail(self, domain, dead=False):
        with self.lock:
            self.fails[domain] = MAX_FAILS_PER_DOMAIN if dead else self.fails.get(domain, 0) + 1
            if self.fails[domain] >= MAX_FAILS_PER_DOMAIN and domain not in self.banned:
                log.warning("skipping %s from now on", domain)
                self.banned.add(domain)

    def network_ok(self):
        host = urlparse(self.probe_url).hostname
        try:
            resolve_uncached(host, 443)
        except OSError as e:
            log.warning("DNS cannot resolve %s (%s)", host, e)
            return False
        try:
            r = requests.get(self.probe_url, timeout=10, headers={"User-Agent": USER_AGENT})
            return r.status_code < 500
        except requests.RequestException as e:
            log.warning("DNS works but %s is unreachable (%s)", self.probe_url, type(e).__name__)
            return False

    def count_error(self):
        with self.lock:
            self.errors_in_a_row += 1
            if self.errors_in_a_row < 20 or not self.online.is_set():
                return
            self.online.clear()
        log.warning("20 errors in a row, checking the connection")
        down_since = time.time()
        waited = self.wait_for_connection(down_since)
        self.resume_after_check(waited)
        if waited:
            log.info("connection works again after %.0f s, continuing", time.time() - down_since)
        else:
            log.info("connection is fine, those were just broken sites")

    def wait_for_connection(self, down_since):
        """Block until the network works. Returns True if it was down."""
        waited = False
        while not self.stop.is_set() and not self.network_ok():
            waited = True
            offline = time.time() - down_since
            if offline > self.max_offline:
                log.error(
                    "no internet for %.0f min, stopping. If DNS and ping to 8.8.8.8 fail on the whole"
                    " server, the campus network has probably blocked it: ask the network admin.",
                    offline / 60,
                )
                self.stop.set()
                break
            log.warning("no connection for %.0f s, checking again in 30 s", offline)
            self.stop.wait(30)
        return waited

    def resume_after_check(self, waited):
        failed = list(self.robots_failed)
        with self.lock:
            if waited:
                forget_dns_failures()
                self.fails.clear()
                self.banned.clear()
                for domain in failed:
                    self.robots.pop(domain, None)
            self.robots_failed.clear()
            self.errors_in_a_row = 0
            self.online.set()

    # --- robots.txt ---

    def allowed(self, url):
        parts = urlparse(url)
        domain = parts.netloc.lower()
        if domain not in self.robots:
            self.load_robots(parts.scheme, domain)
        return self.robots[domain].can_fetch(USER_AGENT, url)

    def load_robots(self, scheme, domain):
        rp, failed = self.download_robots(scheme, domain)
        with self.lock:
            self.robots[domain] = rp
            self.crawl_delays[domain] = float(rp.crawl_delay(USER_AGENT) or 0)
            self.last_visit[domain] = time.time()
            if failed:
                self.robots_failed.add(domain)
        if failed:
            self.count_error()
        else:
            with self.lock:
                self.errors_in_a_row = 0
        if self.domain_delay:
            time.sleep(self.domain_delay)

    def download_robots(self, scheme, domain):
        """Returns (parser, True if the site could not be reached)."""
        rp = urllib.robotparser.RobotFileParser()
        failed = False
        self.limiter.wait(self.stop)
        try:
            r = self.session.get(f"{scheme}://{domain}/robots.txt", timeout=(5, 15))
            if r.status_code == 200:
                rp.parse(r.text.splitlines())
            elif 400 <= r.status_code < 500:
                rp.allow_all = True
            else:
                rp.disallow_all = True
        except requests.RequestException as e:
            rp.disallow_all = True
            failed = True
            self.note_fail()
            if is_dead_host_error(e):
                self.fail(domain, dead=True)
        return rp, failed

    # --- pages ---

    def fetch(self, url):
        """Returns (response or None, status, http code, fetch time in ms)."""
        domain = urlparse(url).netloc.lower()
        self.limiter.wait(self.stop)
        t0 = time.perf_counter()
        try:
            r = self.session.get(url, timeout=(5, 20))
        except requests.RequestException as e:
            fetch_ms = (time.perf_counter() - t0) * 1000
            self.on_fetch_error(url, domain, e)
            return None, f"error_{type(e).__name__}", None, fetch_ms
        fetch_ms = (time.perf_counter() - t0) * 1000
        self.on_response(domain, r)
        status = self.check_response(url, domain, r)
        return (r if status == "ok" else None), status, r.status_code, fetch_ms

    def on_fetch_error(self, url, domain, error):
        self.touch(domain)
        log.info("error %s: %s: %s", url, type(error).__name__, str(error)[-120:])
        self.note_fail()
        self.fail(domain, dead=is_dead_host_error(error))
        self.count_error()

    def on_response(self, domain, r):
        final = urlparse(r.url).netloc.lower()
        with self.lock:
            self.last_visit[domain] = time.time()
            self.errors_in_a_row = 0
            if final not in self.contacted:
                self.contacted.add(final)
                self.new_site_times.append(time.time())

    def check_response(self, url, domain, r):
        code = r.status_code
        if code in (403, 429):
            log.warning("%d from %s", code, url)
            self.fail(domain)
            if code == 429:
                self.stop.wait(60)
            return f"http_{code}"
        if code != 200:
            return f"http_{code}"
        with self.lock:
            self.fails[domain] = 0
        if "text/html" not in r.headers.get("Content-Type", "").lower():
            return "not_html"
        if len(r.content) > 5_000_000:
            return "too_big"
        return "ok"
