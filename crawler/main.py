import argparse
import gzip
import hashlib
import html
import logging
import re
import signal
import socket
import sqlite3
import threading
import time
import urllib.robotparser
import warnings
from datetime import datetime, timezone
from urllib.parse import urldefrag, urljoin, urlparse

import requests
from bs4 import BeautifulSoup
from lingua import Language, LanguageDetectorBuilder
from requests.adapters import HTTPAdapter

try:
    from bs4 import XMLParsedAsHTMLWarning
    warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)
except ImportError:
    pass

USER_AGENT = "UniResearchBot/0.1 (student crawler, NCKU course; contact: 257209@edu.p.lodz.pl)"
MIN_CHARS = 300
MIN_POLISH_CONFIDENCE = 0.8
MIN_LATIN_SHARE = 0.95
MAX_PAGES_PER_DOMAIN = 3000
GOOD_SITE_CAP = 50000
GOOD_SITE_MIN_SAVED = 20
GOOD_SITE_MIN_YIELD = 0.4
DOMAIN_REFRESH_S = 30
SITEMAP_MAX_FILES = 10
SITEMAP_MAX_BYTES = 30_000_000
SITEMAP_SKIP = re.compile(r"image|video|tag|categor|kategori|author|autor", re.I)
SITEMAP_LOC = re.compile(rb"<loc>\s*(?:<!\[CDATA\[)?\s*([^<\]\s]+)", re.I)
MAX_FAILS_PER_DOMAIN = 5
MAX_RETRIES = 2
DNS_TTL = 3600
DNS_FAIL_TTL = 3600

SKIP_EXTENSIONS = (
    ".jpg", ".jpeg", ".png", ".gif", ".webp", ".svg", ".pdf", ".zip", ".rar", ".7z",
    ".mp3", ".mp4", ".avi", ".mov", ".doc", ".docx", ".xls", ".xlsx", ".ppt", ".pptx",
    ".exe", ".dmg", ".iso", ".css", ".js", ".xml", ".rss", ".json",
)

BAD_URL = re.compile(
    r"[?&](sort|order|filter|sid|session|phpsessid|replytocom|share|print|format|lang|date)="
    r"|/(?:login|logout|register|cart|checkout|wp-login|logowanie|zaloguj|rejestracja|zarejestruj"
    r"|koszyk|zamowienie|platnosc|konto|moje-konto|profil|uzytkownik|user)(?:[/?#.]|$)",
    re.I,
)

WIKI_HOST = re.compile(
    r"^([a-z0-9-]+)\.(?:m\.)?(?:wikipedia|wikibooks|wikisource|wikiquote|wikinews"
    r"|wikiversity|wikivoyage|wiktionary)\.org$"
)

SPACE_BEFORE_PUNCT = re.compile(r"\s+([.,!?;:%)\]])")
SPACE_AFTER_OPEN = re.compile(r"([(\[„])\s+")

DETECTOR = LanguageDetectorBuilder.from_languages(
    Language.POLISH, Language.ENGLISH, Language.GERMAN, Language.RUSSIAN, Language.UKRAINIAN,
    Language.CZECH, Language.SLOVAK, Language.LITHUANIAN, Language.FRENCH, Language.SPANISH,
    Language.ITALIAN,
).with_preloaded_language_models().build()

SCHEMA = """
CREATE TABLE IF NOT EXISTS pages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url TEXT NOT NULL UNIQUE,
    domain TEXT NOT NULL,
    title TEXT,
    text TEXT NOT NULL,
    n_chars INTEGER NOT NULL,
    n_words INTEGER NOT NULL,
    polish_confidence REAL NOT NULL,
    text_hash TEXT NOT NULL UNIQUE,
    fetched_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url TEXT NOT NULL UNIQUE,
    domain TEXT NOT NULL,
    depth INTEGER NOT NULL,
    done INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS visits (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    url TEXT NOT NULL,
    domain TEXT NOT NULL,
    started_at TEXT NOT NULL,
    status TEXT NOT NULL,
    http_code INTEGER,
    n_bytes INTEGER,
    fetch_ms REAL,
    process_ms REAL,
    cpu_ms REAL
);
CREATE TABLE IF NOT EXISTS sitemaps (
    domain TEXT PRIMARY KEY,
    fetched_at TEXT NOT NULL,
    n_files INTEGER NOT NULL,
    n_new_urls INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_queue_todo ON queue(done, depth, id);
CREATE INDEX IF NOT EXISTS idx_queue_domain_todo ON queue(domain, done, depth, id);
CREATE INDEX IF NOT EXISTS idx_pages_domain ON pages(domain);
CREATE INDEX IF NOT EXISTS idx_visits_time ON visits(started_at);
"""

log = logging.getLogger("crawler")

_original_getaddrinfo = socket.getaddrinfo
_dns_cache = {}
_dns_failed = {}


def _cached_getaddrinfo(host, port, *args, **kwargs):
    key = (host, port, args, tuple(sorted(kwargs.items())))
    now = time.time()
    hit = _dns_cache.get(key)
    if hit and hit[0] > now:
        return hit[1]
    if _dns_failed.get(host, 0) > now:
        raise socket.gaierror(socket.EAI_NONAME, "cached DNS failure")
    try:
        result = _original_getaddrinfo(host, port, *args, **kwargs)
    except socket.gaierror:
        _dns_failed[host] = now + DNS_FAIL_TTL
        raise
    _dns_cache[key] = (now + DNS_TTL, result)
    return result


socket.getaddrinfo = _cached_getaddrinfo


DEAD_HOST_HINTS = ("NameResolution", "Name or service not known", "cached DNS failure",
                   "Connection refused", "No route to host", "Network is unreachable")


def is_dead_host_error(e: Exception) -> bool:
    if isinstance(e, (requests.exceptions.ConnectTimeout, requests.exceptions.SSLError)):
        return True
    return isinstance(e, requests.exceptions.ConnectionError) and any(h in str(e) for h in DEAD_HOST_HINTS)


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


def clean_text_spacing(text: str) -> str:
    text = SPACE_BEFORE_PUNCT.sub(r"\1", text)
    text = SPACE_AFTER_OPEN.sub(r"\1", text)
    return text.strip()


def latin_share(text: str) -> float:
    letters = [c for c in text if c.isalpha()]
    if not letters:
        return 0.0
    return sum(ord(c) < 0x250 for c in letters) / len(letters)


def foreign_wiki(domain: str) -> bool:
    m = WIKI_HOST.match(domain)
    return bool(m) and m.group(1) != "pl"


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Crawler:
    def __init__(self, db_path, delay, domain_delay, probe_url, max_rps=8.0, new_sites_per_min=15,
                 batch=50, max_offline_min=30, site_caps=None, use_sitemaps=True,
                 tlds=("pl",), max_fails_per_min=10, target=1_000_000):
        self.db = sqlite3.connect(db_path, timeout=30.0, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.executescript(SCHEMA)
        try:
            self.db.execute("ALTER TABLE queue ADD COLUMN tries INTEGER NOT NULL DEFAULT 0")
            self.db.commit()
        except sqlite3.OperationalError:
            pass
        self.delay = delay
        self.domain_delay = domain_delay
        self.probe_url = probe_url
        self.limiter = RateLimiter(max_rps)
        self.new_sites_per_min = new_sites_per_min
        self.new_site_times = []
        self.batch = batch
        self.max_offline = max_offline_min * 60
        self.site_caps = site_caps or {}
        self.use_sitemaps = use_sitemaps
        self.sitemaps_done = {d for (d,) in self.db.execute("SELECT domain FROM sitemaps")}
        self.local = threading.local()
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.online = threading.Event()
        self.online.set()
        self.robots = {}
        self.robots_failed = set()
        self.crawl_delays = {}
        self.last_visit = {}
        self.in_flight = set()
        self.fails = {}
        self.banned = set()
        self.errors_in_a_row = 0
        self.visited = 0
        self.saved = 0
        self.fetch_ms_sum = 0.0
        self.process_ms_sum = 0.0
        self.processed = 0
        self.started = time.time()
        self.queued = dict(self.db.execute("SELECT domain, COUNT(*) FROM queue GROUP BY domain"))

        self.tlds = tuple("." + t.lower().lstrip(".") for t in tlds if t)
        self.max_fails_per_min = max_fails_per_min
        self.fail_times = []
        self.contacted = set()
        self.target = target
        self.pages_at_start = self.db.execute("SELECT COUNT(*) FROM pages").fetchone()[0]
        self.site_saved = {d.lower(): n for d, n in self.db.execute(
            "SELECT domain, COUNT(*) FROM pages GROUP BY domain")}
        self.site_fetched = {}
        for d, n in self.db.execute(
                "SELECT domain, COUNT(*) FROM visits WHERE http_code IS NOT NULL GROUP BY domain"):
            self.site_fetched[d.lower()] = self.site_fetched.get(d.lower(), 0) + n
        self.extra_domains = set(self.site_caps)
        self.candidates = []
        self.todo_count = {}
        self.refreshed_at = 0.0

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

    def add_url(self, url, depth):
        domain = urlparse(url).netloc.lower()
        if not domain or domain in self.banned or not self.domain_ok(domain):
            return False
        if self.queued.get(domain, 0) >= self.cap(domain):
            return False
        cur = self.db.execute(
            "INSERT OR IGNORE INTO queue (url, domain, depth) VALUES (?, ?, ?)",
            (url, domain, depth),
        )
        if cur.rowcount:
            self.queued[domain] = self.queued.get(domain, 0) + 1
            if domain in self.todo_count:
                self.todo_count[domain] += 1
            return True
        return False

    def cap(self, domain):
        if domain in self.site_caps:
            return self.site_caps[domain]
        return GOOD_SITE_CAP if self.is_good(domain) else MAX_PAGES_PER_DOMAIN

    def polite_wait(self, domain):
        with self.lock:
            wait = self.last_visit.get(domain, 0) + self.wait_for(domain) - time.time()
        if wait > 0:
            self.stop.wait(wait)

    def fetch_sitemap(self, url, domain):
        self.polite_wait(domain)
        self.limiter.wait(self.stop)
        try:
            r = self.session.get(url, timeout=(5, 30))
        except requests.RequestException as e:
            log.info("sitemap error %s: %s", url, type(e).__name__)
            return None
        finally:
            with self.lock:
                self.last_visit[domain] = time.time()
        if r.status_code != 200 or len(r.content) > SITEMAP_MAX_BYTES:
            return None
        data = r.content
        if data[:2] == b"\x1f\x8b":
            try:
                data = gzip.decompress(data)
            except (OSError, EOFError):
                return None
        return data

    def load_sitemaps(self, domain, scheme):
        with self.lock:
            if domain in self.sitemaps_done:
                return
            self.sitemaps_done.add(domain)
            rp = self.robots.get(domain)
        todo = list((rp.site_maps() if rp else None) or [f"{scheme}://{domain}/sitemap.xml"])
        seen, files, added = set(), 0, 0
        while todo and files < SITEMAP_MAX_FILES and not self.stop.is_set():
            sm = todo.pop(0)
            if sm in seen:
                continue
            seen.add(sm)
            data = self.fetch_sitemap(sm, domain)
            files += 1
            if not data:
                continue
            locs = [html.unescape(m.decode("utf-8", "ignore")) for m in SITEMAP_LOC.findall(data)]
            if b"<sitemapindex" in data[:5000].lower():
                todo += [u for u in locs if not SITEMAP_SKIP.search(urlparse(u).path)]
                continue
            with self.lock:
                for u in locs:
                    if self.queued.get(domain, 0) >= self.cap(domain):
                        break
                    u = urldefrag(u)[0]
                    p = urlparse(u)
                    if p.scheme not in ("http", "https") or p.netloc.lower() != domain or len(u) > 300:
                        continue
                    if BAD_URL.search(u) or p.path.lower().endswith(SKIP_EXTENSIONS):
                        continue
                    added += self.add_url(u, 1)
                self.db.commit()
            if self.queued.get(domain, 0) >= self.cap(domain):
                break
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO sitemaps VALUES (?, ?, ?, ?)",
                            (domain, utc_now(), files, added))
            self.db.commit()
        if added:
            log.info("sitemap %s: %d new URLs from %d files", domain, added, files)

    def requeue_locked(self, qid, count_try=True):
        self.db.execute(
            "UPDATE queue SET done = 0, tries = tries + ? WHERE id = ? AND tries < ?",
            (int(count_try), qid, MAX_RETRIES),
        )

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

    def next_batch(self):
        with self.lock:
            now = time.time()
            if now - self.refreshed_at > DOMAIN_REFRESH_S:
                self.refresh_candidates_locked()
            self.new_site_times = [t for t in self.new_site_times if now - t < 60]
            self.fail_times = [t for t in self.fail_times if now - t < 60]
            may_open_new = (len(self.new_site_times) < self.new_sites_per_min
                            and len(self.fail_times) < self.max_fails_per_min)
            for stored in self.candidates:
                d = stored.lower()
                if self.todo_count.get(stored, 0) <= 0 or d in self.banned or d in self.in_flight:
                    continue
                if now - self.last_visit.get(d, 0) < self.wait_for(d):
                    continue
                if d not in self.robots and not may_open_new:
                    continue
                batch = self.db.execute(
                    "SELECT id, url, depth FROM queue WHERE domain = ? AND done = 0"
                    " ORDER BY depth, id LIMIT ?", (stored, self.batch),
                ).fetchall()
                if not batch:
                    self.todo_count[stored] = 0
                    continue
                self.db.executemany("UPDATE queue SET done = 1 WHERE id = ?", [(r[0],) for r in batch])
                self.db.commit()
                self.todo_count[stored] -= len(batch)
                self.in_flight.add(d)
                if d not in self.robots and d not in self.contacted:
                    self.new_site_times.append(now)
                self.contacted.add(d)
                return d, batch
            return None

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
            saved = self.site_saved.get(d, 0)
            fetched = max(self.site_fetched.get(d, 0), saved, 1)
            good = 0 if self.is_good(d) else 1
            scored.append((good, depth, -saved / fetched, stored))
            self.todo_count[stored] = n
        scored.sort()
        self.candidates = [s[-1] for s in scored]
        self.refreshed_at = time.time()

    def note_fail(self):
        with self.lock:
            self.fail_times.append(time.time())

    def release_batch(self, rows):
        if not rows:
            return
        with self.lock:
            self.db.executemany("UPDATE queue SET done = 0 WHERE id = ?", [(r[0],) for r in rows])
            self.db.commit()

    def nothing_left(self):
        with self.lock:
            if self.in_flight or time.time() - self.refreshed_at < DOMAIN_REFRESH_S:
                return False
            self.refresh_candidates_locked()
            return not any(self.todo_count.get(s, 0) > 0 for s in self.candidates)

    def wait_for(self, domain):
        return max(self.domain_delay, self.crawl_delays.get(domain, 0.0))

    def fail(self, domain, dead=False):
        with self.lock:
            self.fails[domain] = MAX_FAILS_PER_DOMAIN if dead else self.fails.get(domain, 0) + 1
            if self.fails[domain] >= MAX_FAILS_PER_DOMAIN and domain not in self.banned:
                log.warning("skipping %s from now on", domain)
                self.banned.add(domain)

    def network_ok(self):
        host = urlparse(self.probe_url).hostname
        try:
            _original_getaddrinfo(host, 443)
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
        waited = False
        down_since = time.time()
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
        failed = list(self.robots_failed)
        with self.lock:
            if waited:
                _dns_failed.clear()
                self.fails.clear()
                self.banned.clear()
                for domain in failed:
                    self.robots.pop(domain, None)
            self.robots_failed.clear()
            self.errors_in_a_row = 0
            self.online.set()
        if waited:
            log.info("connection works again after %.0f s, continuing", time.time() - down_since)
        else:
            log.info("connection is fine, those were just broken sites")

    def allowed(self, url):
        parts = urlparse(url)
        domain = parts.netloc.lower()
        if domain not in self.robots:
            rp = urllib.robotparser.RobotFileParser()
            failed = False
            self.limiter.wait(self.stop)
            try:
                r = self.session.get(f"{parts.scheme}://{domain}/robots.txt", timeout=(5, 15))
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
        return self.robots[domain].can_fetch(USER_AGENT, url)

    def fetch(self, url):
        domain = urlparse(url).netloc.lower()
        self.limiter.wait(self.stop)
        t0 = time.perf_counter()
        try:
            r = self.session.get(url, timeout=(5, 20))
        except requests.RequestException as e:
            fetch_ms = (time.perf_counter() - t0) * 1000
            with self.lock:
                self.last_visit[domain] = time.time()
            log.info("error %s: %s: %s", url, type(e).__name__, str(e)[-120:])
            self.note_fail()
            self.fail(domain, dead=is_dead_host_error(e))
            self.count_error()
            return None, f"error_{type(e).__name__}", None, fetch_ms
        fetch_ms = (time.perf_counter() - t0) * 1000

        final = urlparse(r.url).netloc.lower()
        with self.lock:
            self.last_visit[domain] = time.time()
            self.errors_in_a_row = 0
            if final not in self.contacted:
                self.contacted.add(final)
                self.new_site_times.append(time.time())

        code = r.status_code
        if code in (403, 429):
            log.warning("%d from %s", code, url)
            self.fail(domain)
            if code == 429:
                self.stop.wait(60)
            return None, f"http_{code}", code, fetch_ms
        if code != 200:
            return None, f"http_{code}", code, fetch_ms
        with self.lock:
            self.fails[domain] = 0
        if "text/html" not in r.headers.get("Content-Type", "").lower():
            return None, "not_html", code, fetch_ms
        if len(r.content) > 5_000_000:
            return None, "too_big", code, fetch_ms
        return r, "ok", code, fetch_ms

    def save(self, url, soup):
        for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form"]):
            tag.decompose()
        paragraphs = [clean_text_spacing(p.get_text(" ", strip=True)) for p in soup.find_all("p")]
        text = "\n".join(p for p in paragraphs if len(p) >= 40)
        if len(text) < MIN_CHARS:
            return "too_short"

        if latin_share(text[:3000]) < MIN_LATIN_SHARE:
            return "not_latin"
        confidence = DETECTOR.compute_language_confidence(text[:3000], Language.POLISH)
        if confidence < MIN_POLISH_CONFIDENCE:
            return "not_polish"

        title = clean_text_spacing(soup.title.get_text(strip=True)) if soup.title and soup.title.string else None
        text_hash = hashlib.md5(" ".join(text.lower().split()).encode()).hexdigest()
        domain = urlparse(url).netloc.lower()
        with self.lock:
            cur = self.db.execute(
                "INSERT OR IGNORE INTO pages (url, domain, title, text, n_chars, n_words, polish_confidence,"
                " text_hash, fetched_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (url, domain, title, text, len(text), len(text.split()), round(confidence, 4),
                 text_hash, utc_now()),
            )
            return "saved" if cur.rowcount > 0 else "duplicate"

    def find_links(self, base_url, soup):
        links = []
        for a in soup.find_all("a", href=True):
            url = urldefrag(urljoin(base_url, a["href"]))[0]
            if not url.startswith(("http://", "https://")):
                continue
            if len(url) > 300 or BAD_URL.search(url) or urlparse(url).path.lower().endswith(SKIP_EXTENSIONS):
                continue
            if foreign_wiki(urlparse(url).netloc.lower()):
                continue
            links.append(url)
        return links

    def handle(self, qid, url, domain, depth):
        started = utc_now()
        if domain in self.banned:
            with self.lock:
                self.record_visit_locked(url, domain, started, "skipped_dead_site")
                self.db.commit()
            return
        if foreign_wiki(domain):
            with self.lock:
                self.record_visit_locked(url, domain, started, "skipped_foreign_wiki")
                self.db.commit()
            return
        if not self.allowed(url):
            with self.lock:
                unreachable = domain in self.robots_failed
                if unreachable:
                    self.requeue_locked(qid)
                status = "robots_unreachable" if unreachable else "robots_disallowed"
                self.record_visit_locked(url, domain, started, status)
                self.db.commit()
            return

        started = utc_now()
        r, status, code, fetch_ms = self.fetch(url)
        with self.lock:
            self.visited += 1
            visited = self.visited

        links = []
        process_ms = cpu_ms = None
        if r is not None:
            t0, c0 = time.perf_counter(), time.thread_time()
            soup = BeautifulSoup(r.content, "lxml")
            links = self.find_links(r.url, soup)
            status = self.save(r.url, soup)
            process_ms = (time.perf_counter() - t0) * 1000
            cpu_ms = (time.thread_time() - c0) * 1000

        is_polish = status == "saved"
        with self.lock:
            self.saved += is_polish
            if code is not None:
                self.site_fetched[domain] = self.site_fetched.get(domain, 0) + 1
            if is_polish:
                self.site_saved[domain] = self.site_saved.get(domain, 0) + 1
            self.fetch_ms_sum += fetch_ms
            if process_ms is not None:
                self.process_ms_sum += process_ms
                self.processed += 1
            if r is not None and (is_polish or depth == 0):
                for link in links:
                    self.add_url(link, depth + 1)
            if status.startswith("error_"):
                self.requeue_locked(qid)
            self.record_visit_locked(url, domain, started, status, code,
                                     None if r is None else len(r.content),
                                     fetch_ms, process_ms, cpu_ms)
            self.db.commit()

        if visited % 50 == 0:
            with self.lock:
                left = self.db.execute("SELECT COUNT(*) FROM queue WHERE done = 0").fetchone()[0]
                active = len(self.in_flight)
                avg_fetch = self.fetch_ms_sum / max(self.visited, 1)
                avg_process = self.process_ms_sum / max(self.processed, 1)
                new_last_min = len(self.new_site_times)
                fails_last_min = len(self.fail_times)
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
        return status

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

            domain, rows = claimed
            done = 0
            try:
                for qid, url, depth in rows:
                    if self.stop.is_set() or not self.online.is_set():
                        break
                    if domain in self.banned or domain in self.robots_failed:
                        break
                    self.polite_wait(domain)
                    status = None
                    try:
                        status = self.handle(qid, url, domain, depth)
                    except Exception:
                        log.exception("unexpected error on %s", url)
                    done += 1
                    if (status == "saved" and self.use_sitemaps and domain not in self.sitemaps_done
                            and self.is_good(domain)):
                        try:
                            self.load_sitemaps(domain, urlparse(url).scheme)
                        except Exception:
                            log.exception("sitemap failed for %s", domain)
                    with self.lock:
                        self.last_visit[domain] = time.time()
                    if self.delay:
                        self.stop.wait(self.delay)
            finally:
                if domain not in self.banned:
                    self.release_batch(rows[done:])
                with self.lock:
                    self.last_visit[domain] = time.time()
                    self.in_flight.discard(domain)

    def run(self, seeds, hours, max_pages, n_threads):
        with self.lock:
            self.extra_domains |= {urlparse(u).netloc.lower() for u in seeds}
            for url in seeds:
                clean = urldefrag(url)[0]
                if clean.startswith(("http://", "https://")) and len(clean) <= 300:
                    self.add_url(clean, 0)
            self.db.commit()

        self.started = time.time()
        end = time.time() + hours * 3600 if hours else None
        threads = [
            threading.Thread(target=self.worker, name=f"worker-{i}", daemon=True)
            for i in range(n_threads)
        ]
        for t in threads:
            t.start()
        log.info("started %d threads", n_threads)

        try:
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
        finally:
            self.stop.set()
            for t in threads:
                t.join()

        log.info("finished: visited=%d saved=%d", self.visited, self.saved)


def main():
    parser = argparse.ArgumentParser(description="Crawler for Polish text")
    parser.add_argument("--hours", type=float, default=0, help="stop after this many hours, 0 = no limit")
    parser.add_argument("--max-pages", type=int, default=0, help="stop after this many pages, 0 = no limit")
    parser.add_argument("--db", default="polish_corpus.db")
    parser.add_argument("--seeds", default="seeds.txt")
    parser.add_argument("--threads", type=int, default=48,
                        help="worker threads, each on a different site; --max-rps caps the traffic,"
                             " threads only cover slow sites")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds each thread sleeps after every request")
    parser.add_argument("--domain-delay", type=float, default=1.0, help="min seconds between requests to one site")
    parser.add_argument("--probe-url", default="https://pl.wikipedia.org/robots.txt",
                        help="page used to check whether the internet works after many errors in a row")
    parser.add_argument("--max-rps", type=float, default=8.0,
                        help="max requests per second over all threads. 1M pages in 6 days needs"
                             " ~1.9 saved/s; about half of the fetched pages are saved")
    parser.add_argument("--new-sites-per-min", type=int, default=15,
                        help="max never-contacted sites started per minute; many new hosts look like a scan")
    parser.add_argument("--max-fails-per-min", type=int, default=10,
                        help="no new sites are started while this many connections failed in the last minute")
    parser.add_argument("--tlds", default="pl",
                        help="comma-separated TLDs of sites to crawl (seeds, big sites and sites that"
                             " already gave Polish pages are always allowed); empty = any site")
    parser.add_argument("--target", type=int, default=1_000_000,
                        help="pages wanted in the database; only used for the ETA in the log")
    parser.add_argument("--batch", type=int, default=50, help="URLs a thread takes from one site before moving on")
    parser.add_argument("--max-offline-min", type=float, default=30,
                        help="stop when the internet is unreachable for this many minutes")
    parser.add_argument("--big-sites", default="big_sites.txt",
                        help="file with 'domain max_urls' per line: sites allowed more than the default 3000 URLs")
    parser.add_argument("--no-sitemaps", action="store_true", help="do not read sitemaps")
    parser.add_argument("--log", help="write the log to this file")
    args = parser.parse_args()

    def _stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGHUP, _stop)

    logging.basicConfig(
        filename=args.log,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    with open(args.seeds, encoding="utf-8") as f:
        seeds = [line.strip() for line in f if line.strip() and not line.startswith("#")]

    site_caps = {}
    try:
        with open(args.big_sites, encoding="utf-8") as f:
            for line in f:
                parts = line.split("#")[0].split()
                if parts:
                    site_caps[parts[0].lower()] = int(parts[1]) if len(parts) > 1 else 30000
    except FileNotFoundError:
        pass
    log.info("%d sites with a raised URL limit", len(site_caps))

    crawler = Crawler(args.db, args.delay, args.domain_delay, args.probe_url, args.max_rps,
                      args.new_sites_per_min, args.batch, args.max_offline_min,
                      site_caps, not args.no_sitemaps, args.tlds.split(","),
                      args.max_fails_per_min, args.target)
    try:
        crawler.run(seeds, args.hours, args.max_pages, args.threads)
    except KeyboardInterrupt:
        log.info("stopped by user, run again to continue")
    finally:
        with crawler.lock:
            crawler.db.commit()
            crawler.db.close()


if __name__ == "__main__":
    main()
