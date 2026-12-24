"""SQLite schema, setup and the queries run at startup."""
import sqlite3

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


def open_database(db_path):
    db = sqlite3.connect(db_path, timeout=30.0, check_same_thread=False)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.execute("PRAGMA busy_timeout=30000")
    db.executescript(SCHEMA)
    add_tries_column(db)
    return db


def add_tries_column(db):
    try:
        db.execute("ALTER TABLE queue ADD COLUMN tries INTEGER NOT NULL DEFAULT 0")
        db.commit()
    except sqlite3.OperationalError:
        pass


def load_sitemaps_done(db):
    return {d for (d,) in db.execute("SELECT domain FROM sitemaps")}


def load_queued_counts(db):
    return dict(db.execute("SELECT domain, COUNT(*) FROM queue GROUP BY domain"))


def count_pages(db):
    return db.execute("SELECT COUNT(*) FROM pages").fetchone()[0]


def load_site_saved(db):
    return {d.lower(): n for d, n in db.execute("SELECT domain, COUNT(*) FROM pages GROUP BY domain")}


def load_site_fetched(db):
    fetched = {}
    for d, n in db.execute("SELECT domain, COUNT(*) FROM visits WHERE http_code IS NOT NULL GROUP BY domain"):
        fetched[d.lower()] = fetched.get(d.lower(), 0) + n
    return fetched
