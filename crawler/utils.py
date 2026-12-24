"""Small helpers for text, URLs and time."""
from datetime import datetime, timezone
from urllib.parse import urlparse

from config import BAD_URL, SKIP_EXTENSIONS, SPACE_AFTER_OPEN, SPACE_BEFORE_PUNCT, WIKI_HOST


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


def domain_of(url: str) -> str:
    return urlparse(url).netloc.lower()


def is_web_url(url: str) -> bool:
    return url.startswith(("http://", "https://"))


def is_unwanted_url(url: str, path: str) -> bool:
    return bool(BAD_URL.search(url)) or path.lower().endswith(SKIP_EXTENSIONS)
