"""Settings and compiled patterns used across the crawler."""
import re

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
