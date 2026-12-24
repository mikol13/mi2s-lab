"""Extracting text and links from a page, and saving Polish text."""
import hashlib
import warnings
from urllib.parse import urldefrag, urljoin, urlparse

from bs4 import BeautifulSoup
from lingua import Language, LanguageDetectorBuilder

from config import MIN_CHARS, MIN_LATIN_SHARE, MIN_POLISH_CONFIDENCE
from utils import (clean_text_spacing, domain_of, foreign_wiki, is_unwanted_url, is_web_url,
                   latin_share, utc_now)

try:
    from bs4 import XMLParsedAsHTMLWarning
    warnings.filterwarnings("ignore", category=XMLParsedAsHTMLWarning)
except ImportError:
    pass

DETECTOR = LanguageDetectorBuilder.from_languages(
    Language.POLISH, Language.ENGLISH, Language.GERMAN, Language.RUSSIAN, Language.UKRAINIAN,
    Language.CZECH, Language.SLOVAK, Language.LITHUANIAN, Language.FRENCH, Language.SPANISH,
    Language.ITALIAN,
).with_preloaded_language_models().build()


def parse_page(content):
    return BeautifulSoup(content, "lxml")


def find_links(base_url, soup):
    links = []
    for a in soup.find_all("a", href=True):
        url = urldefrag(urljoin(base_url, a["href"]))[0]
        if not is_web_url(url):
            continue
        if len(url) > 300 or is_unwanted_url(url, urlparse(url).path):
            continue
        if foreign_wiki(domain_of(url)):
            continue
        links.append(url)
    return links


def extract_text(soup):
    """Removes menus and scripts from soup, returns the paragraph text."""
    for tag in soup(["script", "style", "noscript", "nav", "header", "footer", "aside", "form"]):
        tag.decompose()
    paragraphs = [clean_text_spacing(p.get_text(" ", strip=True)) for p in soup.find_all("p")]
    return "\n".join(p for p in paragraphs if len(p) >= 40)


def extract_title(soup):
    if soup.title and soup.title.string:
        return clean_text_spacing(soup.title.get_text(strip=True))
    return None


def check_language(text):
    """Returns (rejection status or None, Polish confidence)."""
    if latin_share(text[:3000]) < MIN_LATIN_SHARE:
        return "not_latin", None
    confidence = DETECTOR.compute_language_confidence(text[:3000], Language.POLISH)
    if confidence < MIN_POLISH_CONFIDENCE:
        return "not_polish", confidence
    return None, confidence


class PageMixin:
    def save(self, url, soup):
        text = extract_text(soup)
        if len(text) < MIN_CHARS:
            return "too_short"
        rejected, confidence = check_language(text)
        if rejected:
            return rejected
        return self.insert_page(url, extract_title(soup), text, confidence)

    def insert_page(self, url, title, text, confidence):
        text_hash = hashlib.md5(" ".join(text.lower().split()).encode()).hexdigest()
        domain = domain_of(url)
        with self.lock:
            cur = self.db.execute(
                "INSERT OR IGNORE INTO pages (url, domain, title, text, n_chars, n_words, polish_confidence,"
                " text_hash, fetched_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (url, domain, title, text, len(text), len(text.split()), round(confidence, 4),
                 text_hash, utc_now()),
            )
            return "saved" if cur.rowcount > 0 else "duplicate"
