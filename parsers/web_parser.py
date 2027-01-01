import re
from typing import Optional
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from spejder.config import AppConfig
from spejder.managers.language_manager import (
    translate_text_to_english_if_needed as _translate_text_to_english_if_needed,
)
from spejder.parsers.web_parser_place import (
    _extract_place_from_page_text as _extract_place_from_page_text,
)

# pylint: skip-file

# Sidecar key: original scrape stays available after translated cache fill.
_FETCHED_PAGE_CACHE_PREFIX = "\x1eSPEJDER_FETCHED_PAGE\x1e"


def _fetched_page_cache_key(link: str) -> str:
    return f"{_FETCHED_PAGE_CACHE_PREFIX}{link}"


def _page_cache_lookup(cache: Optional[dict], key: str) -> Optional[str]:
    if cache is None or key not in cache:
        return None
    return cache.get(key, "") or ""


def _scrape_position_page_text(
    position_link: str,
    max_chars: int = 3000,
    timeout_sec: int = 8,
) -> str:
    """Collapsed HTML text as fetched, before translation."""
    link = (position_link or "").strip()
    if not link.startswith(("http://", "https://")):
        return ""

    req = Request(
        link,
        headers={
            "User-Agent": (
                "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
            ),
            "Accept": "text/html,application/xhtml+xml",
        })

    try:
        with urlopen(req, timeout=timeout_sec) as response:
            ctype = (response.headers.get("Content-Type") or "").lower()
            if ctype and "html" not in ctype and "text" not in ctype:
                return ""

            payload = response.read()
            charset = response.headers.get_content_charset() or "utf-8"
            html_text = payload.decode(charset, errors="ignore")
    except (HTTPError, URLError, TimeoutError, ValueError):
        return ""
    except Exception:
        return ""

    html_low = html_text.lower()
    linkedin_apply_marker = ""
    if "linkedin.com/" in link.lower() and "public_jobs_apply-link-onsite" in html_low:
        linkedin_apply_marker = "Easy Apply"

    soup = BeautifulSoup(html_text, "html.parser")
    for node in soup(["script", "style", "noscript"]):
        node.decompose()

    text = " ".join(soup.get_text(" ", strip=True).split())
    if linkedin_apply_marker and not re.search(r'(?i)easy\s*apply|apply\s*with\s*linkedin', text):
        text = f"{linkedin_apply_marker} {text}".strip()
    if not text:
        return ""
    return text[:max_chars]


def _extract_position_page_text(
    position_link: str,
    runtime_profile: Optional[AppConfig] = None,
    translation_cache: Optional[dict[str, str]] = None,
    max_chars: int = 3000,
    timeout_sec: int = 8,
    translate: bool = True,
) -> str:
    text = _scrape_position_page_text(
        position_link, max_chars=max_chars, timeout_sec=timeout_sec
    )
    if not text or not translate:
        return text
    return _translate_text_to_english_if_needed(
        text,
        runtime_profile=runtime_profile,
        translation_cache=translation_cache,)


def _get_position_page_fetched_text(
    position_link: str,
    page_context_cache: Optional[dict] = None,
    max_chars: int = 3000,
    timeout_sec: int = 8,
) -> str:
    """Page text as fetched. Stated-place capture uses this, including source labels."""
    link = (position_link or "").strip()
    if not link:
        return ""
    cached = _page_cache_lookup(page_context_cache, _fetched_page_cache_key(link))
    if cached is not None:
        return cached

    fetched = _extract_position_page_text(
        link,
        max_chars=max_chars,
        timeout_sec=timeout_sec,
        translate=False,)
    if page_context_cache is not None:
        page_context_cache[_fetched_page_cache_key(link)] = fetched
    return fetched


def _get_position_page_context(
    position_link: str,
    runtime_profile: Optional[AppConfig] = None,
    page_context_cache: Optional[dict] = None,
    translation_cache: Optional[dict[str, str]] = None,
) -> str:
    link = (position_link or "").strip()
    if not link:
        return ""
    cached = _page_cache_lookup(page_context_cache, link)
    if cached is not None:
        return cached

    fetched = _get_position_page_fetched_text(
        link, page_context_cache=page_context_cache
    )
    page_context = ""
    if fetched:
        page_context = _translate_text_to_english_if_needed(
            fetched,
            runtime_profile=runtime_profile,
            translation_cache=translation_cache,)
    if page_context_cache is not None:
        page_context_cache[link] = page_context
    return page_context


def _append_page_context_to_raw_text(
    raw_text: str,
    position_link: str,
    page_context: str,
    max_chars: int = 9000,
    page_max_chars: int = 3000,
) -> str:
    """Append scraped page text, reserving budget so the page tail is not end-truncated.

    Truncates non-page (title/summary/raw) first; the page block (up to
    ``page_max_chars``) is kept intact within ``max_chars``.
    """
    base_raw = (raw_text or "").strip()
    link = (position_link or "").strip()
    context = (page_context or "").strip()
    if not context:
        return base_raw[:max_chars]
    context = context[: max(0, int(page_max_chars))]
    if not base_raw:
        return context[:max_chars]
    if not link:
        return base_raw[:max_chars]

    marker = f"[POSITION_PAGE_CONTEXT {link}]"
    if marker in base_raw:
        return base_raw[:max_chars]

    overhead = len(f"\n\n{marker}\n")
    # If marker + page alone exceed the total cap, keep the page head.
    if overhead + len(context) >= max_chars:
        ctx_budget = max(0, max_chars - overhead)
        return f"{marker}\n{context[:ctx_budget]}".strip()[:max_chars]

    suffix = f"\n\n{marker}\n{context}"
    base_budget = max_chars - len(suffix)
    base_trimmed = base_raw[:base_budget].rstrip()
    if not base_trimmed:
        return f"{marker}\n{context}".strip()[:max_chars]
    return f"{base_trimmed}{suffix}"
