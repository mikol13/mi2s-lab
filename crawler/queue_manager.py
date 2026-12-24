"""Which URLs get queued, and which site a thread works on next."""
import time
from urllib.parse import urlparse

from config import (DOMAIN_REFRESH_S, GOOD_SITE_CAP, GOOD_SITE_MIN_SAVED, GOOD_SITE_MIN_YIELD,
                    MAX_PAGES_PER_DOMAIN, MAX_RETRIES)
from utils import foreign_wiki


class QueueMixin:
    def domain_ok(self, domain):
        if foreign_wiki(domain):
            return False
        host = domain.split(":")[0]
        if not self.tlds or host.endswith(self.tlds):
            return True
        return domain in self.extra_domains or self.site_saved.get(domain, 0) > 0

    def is_good(self, domain):
        saved = self.site_saved.get(domain, 0)
        fetched = max(self.site_fetched.get(domain, 0), saved)
        return saved >= GOOD_SITE_MIN_SAVED and saved / fetched >= GOOD_SITE_MIN_YIELD

    def cap(self, domain):
        if domain in self.site_caps:
            return self.site_caps[domain]
        return GOOD_SITE_CAP if self.is_good(domain) else MAX_PAGES_PER_DOMAIN

    def is_full(self, domain):
        return self.queued.get(domain, 0) >= self.cap(domain)

    def add_url(self, url, depth):
        domain = urlparse(url).netloc.lower()
        if not domain or domain in self.banned or not self.domain_ok(domain):
            return False
        if self.is_full(domain):
            return False
        cur = self.db.execute(
            "INSERT OR IGNORE INTO queue (url, domain, depth) VALUES (?, ?, ?)",
            (url, domain, depth),
        )
        if not cur.rowcount:
            return False
        self.queued[domain] = self.queued.get(domain, 0) + 1
        if domain in self.todo_count:
            self.todo_count[domain] += 1
        return True

    def requeue_locked(self, qid, count_try=True):
        self.db.execute(
            "UPDATE queue SET done = 0, tries = tries + ? WHERE id = ? AND tries < ?",
            (int(count_try), qid, MAX_RETRIES),
        )

    def release_batch(self, rows):
        if not rows:
            return
        with self.lock:
            self.db.executemany("UPDATE queue SET done = 0 WHERE id = ?", [(r[0],) for r in rows])
            self.db.commit()

    def next_batch(self):
        with self.lock:
            now = time.time()
            if now - self.refreshed_at > DOMAIN_REFRESH_S:
                self.refresh_candidates_locked()
            may_open_new = self.may_open_new_locked(now)
            for stored in self.candidates:
                if not self.is_ready_locked(stored, now, may_open_new):
                    continue
                batch = self.claim_batch_locked(stored)
                if not batch:
                    continue
                d = stored.lower()
                self.mark_contacted_locked(d, now)
                return d, batch
            return None

    def may_open_new_locked(self, now):
        self.new_site_times = [t for t in self.new_site_times if now - t < 60]
        self.fail_times = [t for t in self.fail_times if now - t < 60]
        return (len(self.new_site_times) < self.new_sites_per_min
                and len(self.fail_times) < self.max_fails_per_min)

    def is_ready_locked(self, stored, now, may_open_new):
        d = stored.lower()
        if self.todo_count.get(stored, 0) <= 0 or d in self.banned or d in self.in_flight:
            return False
        if now - self.last_visit.get(d, 0) < self.wait_for(d):
            return False
        return d in self.robots or may_open_new

    def claim_batch_locked(self, stored):
        batch = self.db.execute(
            "SELECT id, url, depth FROM queue WHERE domain = ? AND done = 0"
            " ORDER BY depth, id LIMIT ?", (stored, self.batch),
        ).fetchall()
        if not batch:
            self.todo_count[stored] = 0
            return batch
        self.db.executemany("UPDATE queue SET done = 1 WHERE id = ?", [(r[0],) for r in batch])
        self.db.commit()
        self.todo_count[stored] -= len(batch)
        self.in_flight.add(stored.lower())
        return batch

    def mark_contacted_locked(self, domain, now):
        if domain not in self.robots and domain not in self.contacted:
            self.new_site_times.append(now)
        self.contacted.add(domain)

    def refresh_candidates_locked(self):
        rows = self.db.execute(
            "SELECT domain, MIN(depth), COUNT(*) FROM queue WHERE done = 0 GROUP BY domain"
        ).fetchall()
        scored = []
        self.todo_count = {}
        for stored, depth, n in rows:
            d = stored.lower()
            if d in self.banned or not self.domain_ok(d):
                continue
            scored.append((*self.score(d, depth), stored))
            self.todo_count[stored] = n
        scored.sort()
        self.candidates = [s[-1] for s in scored]
        self.refreshed_at = time.time()

    def score(self, domain, depth):
        """Sort key of a site, lower comes first."""
        saved = self.site_saved.get(domain, 0)
        fetched = max(self.site_fetched.get(domain, 0), saved, 1)
        good = 0 if self.is_good(domain) else 1
        return good, depth, -saved / fetched

    def nothing_left(self):
        with self.lock:
            if self.in_flight or time.time() - self.refreshed_at < DOMAIN_REFRESH_S:
                return False
            self.refresh_candidates_locked()
            return not any(self.todo_count.get(s, 0) > 0 for s in self.candidates)
