import argparse
import hashlib
import logging
import re
import signal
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
MAX_FAILS_PER_DOMAIN = 5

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
CREATE INDEX IF NOT EXISTS idx_queue_todo ON queue(done, depth, id);
CREATE INDEX IF NOT EXISTS idx_pages_domain ON pages(domain);
"""

log = logging.getLogger("crawler")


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


class Crawler:
    def __init__(self, db_path, delay, domain_delay, probe_url, max_rps=8.0, new_sites_per_min=15,
                 max_offline_min=30, tlds=("pl",), max_fails_per_min=10):
        self.db = sqlite3.connect(db_path, timeout=30.0, check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA busy_timeout=30000")
        self.db.executescript(SCHEMA)
        self.delay = delay
        self.domain_delay = domain_delay
        self.probe_url = probe_url
        self.limiter = RateLimiter(max_rps)
        self.new_sites_per_min = new_sites_per_min
        self.new_site_times = []
        self.max_offline = max_offline_min * 60
        self.max_fails_per_min = max_fails_per_min
        self.fail_times = []
        self.contacted = set()
        self.tlds = tuple("." + t.lower().lstrip(".") for t in tlds if t)
        self.extra_domains = set()
        self.site_saved = {d.lower(): n for d, n in self.db.execute(
            "SELECT domain, COUNT(*) FROM pages GROUP BY domain")}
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
        self.started = time.time()
        self.queued = dict(self.db.execute("SELECT domain, COUNT(*) FROM queue GROUP BY domain"))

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

    def add_url(self, url, depth):
        domain = urlparse(url).netloc.lower()
        if not domain or domain in self.banned or not self.domain_ok(domain):
            return
        if self.queued.get(domain, 0) >= MAX_PAGES_PER_DOMAIN:
            return
        cur = self.db.execute(
            "INSERT OR IGNORE INTO queue (url, domain, depth) VALUES (?, ?, ?)",
            (url, domain, depth),
        )
        if cur.rowcount:
            self.queued[domain] = self.queued.get(domain, 0) + 1

    def next_url(self):
        with self.lock:
            now = time.time()
            busy = [d for d, t in list(self.last_visit.items()) if now - t < self.wait_for(d)]
            busy += list(self.banned)
            busy += list(self.in_flight)
            busy = list(dict.fromkeys(busy))
            self.new_site_times = [t for t in self.new_site_times if now - t < 60]
            self.fail_times = [t for t in self.fail_times if now - t < 60]
            may_open_new = (len(self.new_site_times) < self.new_sites_per_min
                            and len(self.fail_times) < self.max_fails_per_min)
            deferred = []
            while True:
                skip = busy + deferred
                sql = "SELECT id, url, domain, depth FROM queue WHERE done = 0"
                if skip:
                    sql += f" AND domain NOT IN ({','.join('?' * len(skip))})"
                row = self.db.execute(sql + " ORDER BY depth, id LIMIT 1", skip).fetchone()
                if row is None:
                    return None
                domain = row[2].lower()
                if not self.domain_ok(domain):
                    self.db.execute("UPDATE queue SET done = 2 WHERE id = ?", (row[0],))
                    self.db.commit()
                    continue
                if domain not in self.robots and not may_open_new:
                    deferred.append(row[2])
                    if len(deferred) >= 50:
                        return None
                    continue
                self.db.execute("UPDATE queue SET done = 1 WHERE id = ?", (row[0],))
                self.db.commit()
                self.in_flight.add(domain)
                if domain not in self.robots and domain not in self.contacted:
                    self.new_site_times.append(now)
                self.contacted.add(domain)
                return (row[0], row[1], domain, row[3])

    def nothing_left(self):
        with self.lock:
            banned = list(self.banned)
            sql = "SELECT 1 FROM queue WHERE done = 0"
            if banned:
                sql += f" AND domain NOT IN ({','.join('?' * len(banned))})"
            todo = self.db.execute(sql + " LIMIT 1", banned).fetchone()
            return todo is None and not self.in_flight

    def wait_for(self, domain):
        return max(self.domain_delay, self.crawl_delays.get(domain, 0.0))

    def fail(self, domain):
        with self.lock:
            self.fails[domain] = self.fails.get(domain, 0) + 1
            if self.fails[domain] >= MAX_FAILS_PER_DOMAIN and domain not in self.banned:
                log.warning("skipping %s from now on", domain)
                self.banned.add(domain)

    def note_fail(self):
        with self.lock:
            self.fail_times.append(time.time())

    def network_ok(self):
        try:
            r = requests.get(self.probe_url, timeout=10, headers={"User-Agent": USER_AGENT})
            return r.status_code < 500
        except requests.RequestException:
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
            except requests.RequestException:
                rp.disallow_all = True
                failed = True
                self.note_fail()
            with self.lock:
                self.robots[domain] = rp
                self.crawl_delays[domain] = float(rp.crawl_delay(USER_AGENT) or 0)
                self.last_visit[domain] = time.time()
            if failed:
                with self.lock:
                    self.robots_failed.add(domain)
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
        try:
            r = self.session.get(url, timeout=(5, 20))
        except requests.RequestException as e:
            log.info("error %s: %s: %s", url, type(e).__name__, str(e)[-120:])
            self.note_fail()
            self.fail(domain)
            self.count_error()
            return None
        finally:
            with self.lock:
                self.last_visit[domain] = time.time()

        final = urlparse(r.url).netloc.lower()
        with self.lock:
            self.errors_in_a_row = 0
            if final not in self.contacted:
                self.contacted.add(final)
                self.new_site_times.append(time.time())

        if r.status_code in (403, 429):
            log.warning("%d from %s", r.status_code, url)
            self.fail(domain)
            if r.status_code == 429:
                self.stop.wait(60)
            return None
        if r.status_code != 200:
            return None
        with self.lock:
            self.fails[domain] = 0
        if "text/html" not in r.headers.get("Content-Type", "").lower():
            return None
        if len(r.content) > 5_000_000:
            return None
        return r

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
                (
                    url,
                    domain,
                    title,
                    text,
                    len(text),
                    len(text.split()),
                    round(confidence, 4),
                    text_hash,
                    datetime.now(timezone.utc).isoformat(timespec="seconds"),
                ),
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

    def handle(self, url, domain, depth):
        if domain in self.banned or not self.allowed(url):
            return
        r = self.fetch(url)
        with self.lock:
            self.visited += 1
            visited = self.visited

        links = []
        status = None
        if r is not None:
            soup = BeautifulSoup(r.content, "html.parser")
            links = self.find_links(r.url, soup)
            status = self.save(r.url, soup)

        is_polish = status == "saved"
        with self.lock:
            self.saved += is_polish
            if is_polish:
                self.site_saved[domain] = self.site_saved.get(domain, 0) + 1
            if r is not None and (is_polish or depth == 0):
                for link in links:
                    self.add_url(link, depth + 1)
            self.db.commit()

        if visited % 50 == 0:
            with self.lock:
                left = self.db.execute("SELECT COUNT(*) FROM queue WHERE done = 0").fetchone()[0]
                active = len(self.in_flight)
                new_last_min = len(self.new_site_times)
                fails_last_min = len(self.fail_times)
            hours = max(time.time() - self.started, 1) / 3600
            log.info(
                "visited=%d saved=%d in_queue=%d active_sites=%d speed=%.0f saved/hour"
                " new_sites_last_min=%d failed_conns_last_min=%d",
                visited, self.saved, left, active, self.saved / hours, new_last_min, fails_last_min,
            )

    def worker(self):
        while not self.stop.is_set():
            if not self.online.wait(1):
                continue
            try:
                row = self.next_url()
                empty = row is None and self.nothing_left()
            except Exception:
                log.exception("could not get the next url")
                time.sleep(1)
                continue
            if row is None:
                if empty:
                    log.info("queue is empty")
                    self.stop.set()
                    break
                time.sleep(0.5)
                continue

            qid, url, domain, depth = row
            try:
                self.handle(url, domain, depth)
            except Exception:
                log.exception("unexpected error on %s", url)
            finally:
                with self.lock:
                    self.last_visit[domain] = time.time()
                    self.in_flight.discard(domain)
            if self.delay:
                time.sleep(self.delay)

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
    parser.add_argument("--threads", type=int, default=32, help="number of worker threads, each works on a different site")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds each thread sleeps after every request")
    parser.add_argument("--domain-delay", type=float, default=1.0, help="min seconds between requests to one site")
    parser.add_argument("--probe-url", default="https://pl.wikipedia.org/robots.txt",
                        help="page used to check whether the internet works after many errors in a row")
    parser.add_argument("--max-rps", type=float, default=8.0,
                        help="max requests per second over all threads")
    parser.add_argument("--new-sites-per-min", type=int, default=15,
                        help="max never-contacted sites started per minute; many new hosts look like a scan")
    parser.add_argument("--max-fails-per-min", type=int, default=10,
                        help="no new sites are started while this many connections failed in the last minute")
    parser.add_argument("--max-offline-min", type=float, default=30,
                        help="stop when the internet is unreachable for this many minutes")
    parser.add_argument("--tlds", default="pl",
                        help="comma-separated TLDs of sites to crawl (seeds and sites that already gave"
                             " Polish pages are always allowed); empty = any site")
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

    crawler = Crawler(args.db, args.delay, args.domain_delay, args.probe_url, args.max_rps,
                      args.new_sites_per_min, args.max_offline_min, args.tlds.split(","),
                      args.max_fails_per_min)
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
