"""The Crawler class: shared state, processing one URL, and the worker threads."""
import logging
import threading
import time
from urllib.parse import urldefrag, urlparse

import database
from network import NetworkMixin
from pages import PageMixin, find_links, parse_page
from queue_manager import QueueMixin
from rate_limiter import RateLimiter
from sitemaps import SitemapMixin
from utils import foreign_wiki, is_web_url, utc_now

log = logging.getLogger("crawler")


class Crawler(QueueMixin, NetworkMixin, SitemapMixin, PageMixin):
    def __init__(self, db_path, delay, domain_delay, probe_url, max_rps=8.0, new_sites_per_min=15,
                 batch=50, max_offline_min=30, site_caps=None, use_sitemaps=True,
                 tlds=("pl",), max_fails_per_min=10, target=1_000_000):
        self.db = database.open_database(db_path)
        self.delay = delay
        self.domain_delay = domain_delay
        self.probe_url = probe_url
        self.limiter = RateLimiter(max_rps)
        self.new_sites_per_min = new_sites_per_min
        self.batch = batch
        self.max_offline = max_offline_min * 60
        self.site_caps = site_caps or {}
        self.use_sitemaps = use_sitemaps
        self.tlds = tuple("." + t.lower().lstrip(".") for t in tlds if t)
        self.max_fails_per_min = max_fails_per_min
        self.target = target
        self._init_threading()
        self._init_site_state()
        self._init_stats()
        self._load_from_database()

    def _init_threading(self):
        self.local = threading.local()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.online = threading.Event()
        self.online.set()

    def _init_site_state(self):
        self.robots = {}
        self.robots_failed = set()
        self.crawl_delays = {}
        self.last_visit = {}
        self.in_flight = set()
        self.fails = {}
        self.banned = set()
        self.errors_in_a_row = 0
        self.new_site_times = []
        self.fail_times = []
        self.contacted = set()
        self.extra_domains = set(self.site_caps)
        self.candidates = []
        self.todo_count = {}
        self.refreshed_at = 0.0

    def _init_stats(self):
        self.visited = 0
        self.saved = 0
        self.fetch_ms_sum = 0.0
        self.process_ms_sum = 0.0
        self.processed = 0
        self.started = time.time()

    def _load_from_database(self):
        self.sitemaps_done = database.load_sitemaps_done(self.db)
        self.queued = database.load_queued_counts(self.db)
        self.pages_at_start = database.count_pages(self.db)
        self.site_saved = database.load_site_saved(self.db)
        self.site_fetched = database.load_site_fetched(self.db)

    # --- one URL ---

    def handle(self, qid, url, domain, depth):
        started = utc_now()
        if domain in self.banned:
            self.record_skip(url, domain, started, "skipped_dead_site")
            return
        if foreign_wiki(domain):
            self.record_skip(url, domain, started, "skipped_foreign_wiki")
            return
        if not self.allowed(url):
            self.record_robots_block(qid, url, domain, started)
            return

        started = utc_now()
        r, status, code, fetch_ms = self.fetch(url)
        with self.lock:
            self.visited += 1
            visited = self.visited

        links = []
        process_ms = cpu_ms = None
        if r is not None:
            links, status, process_ms, cpu_ms = self.process_page(r)

        self.store_result(qid, url, domain, depth, started, r, status, code, links,
                          fetch_ms, process_ms, cpu_ms)
        if visited % 50 == 0:
            self.log_progress()
        return status

    def record_visit_locked(self, url, domain, started, status, code=None, n_bytes=None,
                            fetch_ms=None, process_ms=None, cpu_ms=None):
        self.db.execute(
            "INSERT INTO visits (url, domain, started_at, status, http_code, n_bytes, fetch_ms,"
            " process_ms, cpu_ms) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (url, domain, started, status, code, n_bytes,
             None if fetch_ms is None else round(fetch_ms, 1),
             None if process_ms is None else round(process_ms, 1),
             None if cpu_ms is None else round(cpu_ms, 1)),
        )

    def record_skip(self, url, domain, started, status):
        with self.lock:
            self.record_visit_locked(url, domain, started, status)
            self.db.commit()

    def record_robots_block(self, qid, url, domain, started):
        with self.lock:
            unreachable = domain in self.robots_failed
            if unreachable:
                self.requeue_locked(qid)
            status = "robots_unreachable" if unreachable else "robots_disallowed"
            self.record_visit_locked(url, domain, started, status)
            self.db.commit()

    def process_page(self, response):
        """Returns (links, status, process time in ms, CPU time in ms)."""
        t0, c0 = time.perf_counter(), time.thread_time()
        soup = parse_page(response.content)
        # links first: save() removes menus, which hold many of them
        links = find_links(response.url, soup)
        status = self.save(response.url, soup)
        process_ms = (time.perf_counter() - t0) * 1000
        cpu_ms = (time.thread_time() - c0) * 1000
        return links, status, process_ms, cpu_ms

    def store_result(self, qid, url, domain, depth, started, r, status, code, links,
                     fetch_ms, process_ms, cpu_ms):
        is_polish = status == "saved"
        with self.lock:
            self.update_stats_locked(domain, is_polish, code, fetch_ms, process_ms)
            if r is not None and (is_polish or depth == 0):
                for link in links:
                    self.add_url(link, depth + 1)
            if status.startswith("error_"):
                self.requeue_locked(qid)
            self.record_visit_locked(url, domain, started, status, code,
                                     None if r is None else len(r.content),
                                     fetch_ms, process_ms, cpu_ms)
            self.db.commit()

    def update_stats_locked(self, domain, is_polish, code, fetch_ms, process_ms):
        self.saved += is_polish
        if code is not None:
            self.site_fetched[domain] = self.site_fetched.get(domain, 0) + 1
        if is_polish:
            self.site_saved[domain] = self.site_saved.get(domain, 0) + 1
        self.fetch_ms_sum += fetch_ms
        if process_ms is not None:
            self.process_ms_sum += process_ms
            self.processed += 1

    def log_progress(self):
        with self.lock:
            left = self.db.execute("SELECT COUNT(*) FROM queue WHERE done = 0").fetchone()[0]
            active = len(self.in_flight)
            avg_fetch = self.fetch_ms_sum / max(self.visited, 1)
            avg_process = self.process_ms_sum / max(self.processed, 1)
            new_last_min = len(self.new_site_times)
            fails_last_min = len(self.fail_times)
            visited = self.visited
        hours = max(time.time() - self.started, 1) / 3600
        speed = self.saved / hours
        total = self.pages_at_start + self.saved
        eta_days = (self.target - total) / speed / 24 if speed and total < self.target else 0
        log.info(
            "visited=%d saved=%d total_pages=%d/%d eta=%.1f days in_queue=%d active_sites=%d"
            " speed=%.0f saved/hour avg_fetch=%.0fms avg_process=%.0fms"
            " new_sites_last_min=%d failed_conns_last_min=%d",
            visited, self.saved, total, self.target, eta_days, left, active, speed,
            avg_fetch, avg_process, new_last_min, fails_last_min,
        )

    # --- worker threads ---

    def worker(self):
        while not self.stop.is_set():
            if not self.online.wait(1):
                continue
            try:
                claimed = self.next_batch()
                empty = claimed is None and self.nothing_left()
            except Exception:
                log.exception("could not get the next site")
                time.sleep(1)
                continue
            if claimed is None:
                if empty:
                    log.info("queue is empty")
                    self.stop.set()
                    break
                time.sleep(0.5)
                continue
            self.crawl_batch(*claimed)

    def crawl_batch(self, domain, rows):
        done = 0
        try:
            for qid, url, depth in rows:
                if self.stop.is_set() or not self.online.is_set():
                    break
                if domain in self.banned or domain in self.robots_failed:
                    break
                status = self.crawl_one(qid, url, domain, depth)
                done += 1
                self.after_url(url, domain, status)
        finally:
            if domain not in self.banned:
                self.release_batch(rows[done:])
            with self.lock:
                self.last_visit[domain] = time.time()
                self.in_flight.discard(domain)

    def crawl_one(self, qid, url, domain, depth):
        self.polite_wait(domain)
        try:
            return self.handle(qid, url, domain, depth)
        except Exception:
            log.exception("unexpected error on %s", url)
            return None

    def after_url(self, url, domain, status):
        if (status == "saved" and self.use_sitemaps and domain not in self.sitemaps_done
                and self.is_good(domain)):
            try:
                self.load_sitemaps(domain, urlparse(url).scheme)
            except Exception:
                log.exception("sitemap failed for %s", domain)
        self.touch(domain)
        if self.delay:
            self.stop.wait(self.delay)

    # --- whole run ---

    def add_seeds(self, seeds):
        with self.lock:
            self.extra_domains |= {urlparse(u).netloc.lower() for u in seeds}
            for url in seeds:
                clean = urldefrag(url)[0]
                if is_web_url(clean) and len(clean) <= 300:
                    self.add_url(clean, 0)
            self.db.commit()

    def start_threads(self, n_threads):
        threads = [
            threading.Thread(target=self.worker, name=f"worker-{i}", daemon=True)
            for i in range(n_threads)
        ]
        for t in threads:
            t.start()
        log.info("started %d threads", n_threads)
        return threads

    def wait_until_done(self, threads, end, max_pages):
        while not self.stop.is_set():
            time.sleep(1)
            if end and time.time() > end:
                log.info("time limit reached")
                break
            if max_pages and self.visited >= max_pages:
                log.info("page limit reached")
                break
            if not any(t.is_alive() for t in threads):
                log.error("all worker threads stopped")
                break

    def run(self, seeds, hours, max_pages, n_threads):
        self.add_seeds(seeds)
        self.started = time.time()
        end = time.time() + hours * 3600 if hours else None
        threads = self.start_threads(n_threads)
        try:
            self.wait_until_done(threads, end, max_pages)
        finally:
            self.stop.set()
            for t in threads:
                t.join()
        log.info("finished: visited=%d saved=%d", self.visited, self.saved)

    def close(self):
        with self.lock:
            self.db.commit()
            self.db.close()
