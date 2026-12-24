"""Reading sitemaps of sites that give many Polish pages."""
import gzip
import html
import logging
from urllib.parse import urldefrag, urlparse

import requests

from config import SITEMAP_LOC, SITEMAP_MAX_BYTES, SITEMAP_MAX_FILES, SITEMAP_SKIP
from utils import is_unwanted_url, utc_now

log = logging.getLogger("crawler")


class SitemapMixin:
    def load_sitemaps(self, domain, scheme):
        with self.lock:
            if domain in self.sitemaps_done:
                return
            self.sitemaps_done.add(domain)
            rp = self.robots.get(domain)
        todo = list((rp.site_maps() if rp else None) or [f"{scheme}://{domain}/sitemap.xml"])
        files, added = self.walk_sitemaps(domain, todo)
        self.record_sitemap(domain, files, added)
        if added:
            log.info("sitemap %s: %d new URLs from %d files", domain, added, files)

    def walk_sitemaps(self, domain, todo):
        """Returns (files requested, URLs added)."""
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
            locs = self.parse_locs(data)
            if b"<sitemapindex" in data[:5000].lower():
                todo += [u for u in locs if not SITEMAP_SKIP.search(urlparse(u).path)]
                continue
            added += self.add_sitemap_urls(domain, locs)
            if self.is_full(domain):
                break
        return files, added

    def fetch_sitemap(self, url, domain):
        self.polite_wait(domain)
        self.limiter.wait(self.stop)
        try:
            r = self.session.get(url, timeout=(5, 30))
        except requests.RequestException as e:
            log.info("sitemap error %s: %s", url, type(e).__name__)
            return None
        finally:
            self.touch(domain)
        if r.status_code != 200 or len(r.content) > SITEMAP_MAX_BYTES:
            return None
        return self.unpack(r.content)

    @staticmethod
    def unpack(data):
        if data[:2] != b"\x1f\x8b":
            return data
        try:
            return gzip.decompress(data)
        except (OSError, EOFError):
            return None

    @staticmethod
    def parse_locs(data):
        return [html.unescape(m.decode("utf-8", "ignore")) for m in SITEMAP_LOC.findall(data)]

    def add_sitemap_urls(self, domain, locs):
        added = 0
        with self.lock:
            for u in locs:
                if self.is_full(domain):
                    break
                u = urldefrag(u)[0]
                p = urlparse(u)
                if p.scheme not in ("http", "https") or p.netloc.lower() != domain or len(u) > 300:
                    continue
                if is_unwanted_url(u, p.path):
                    continue
                added += self.add_url(u, 1)
            self.db.commit()
        return added

    def record_sitemap(self, domain, files, added):
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO sitemaps VALUES (?, ?, ?, ?)",
                            (domain, utc_now(), files, added))
            self.db.commit()
