"""Stated-then-alias place resolution (ADR-0018)."""

from __future__ import annotations

import re

from spejder.db.places import list_place_alias_search_rows, place_alias_key
from spejder.db.places_flags import PLACE_FLAG_AVOID, PLACE_FLAG_PROMOTE, place_has_flag
from spejder.parsers.web_parser import _extract_place_from_page_text

UNKNOWN_PLACE = "unknown"
_WORD_CHAR = r"0-9A-Za-zÆØÅæøå"
_OFFICE_LIST_RE = re.compile(
    rf"\b[{_WORD_CHAR}][{_WORD_CHAR}.\-]*(?:\s*,\s*[{_WORD_CHAR}][{_WORD_CHAR}.\-]*)+\b"
)


def _whole_alias_regex(alias: str) -> re.Pattern[str] | None:
    text = (alias or "").strip()
    if not text:
        return None
    escaped = re.escape(text)
    return re.compile(
        rf"(?<![{_WORD_CHAR}]){escaped}(?![{_WORD_CHAR}])",
        flags=re.IGNORECASE,
    )


def _office_list_spans(haystack: str) -> list[tuple[int, int]]:
    return [(m.start(), m.end()) for m in _OFFICE_LIST_RE.finditer(haystack or "")]


def _span_inside(span: tuple[int, int], containers: list[tuple[int, int]]) -> bool:
    start, end = span
    return any(c_start <= start and end <= c_end for c_start, c_end in containers)


def _alias_hits_in_text(haystack: str, alias_rows: list[dict]) -> list[dict]:
    text = haystack or ""
    if not text.strip() or not alias_rows:
        return []

    alias_keys = {
        place_alias_key(str(row.get("alias_raw") or ""))
        for row in alias_rows
        if str(row.get("alias_raw") or "").strip()
    }
    list_spans = [
        span
        for span in _office_list_spans(text)
        if place_alias_key(text[span[0] : span[1]]) not in alias_keys
    ]

    ranked = sorted(
        alias_rows,
        key=lambda row: len(str(row.get("alias_raw") or "")),
        reverse=True,
    )
    occupied: list[tuple[int, int]] = []
    hits: list[dict] = []
    seen_place_ids: set[int] = set()
    for row in ranked:
        alias = str(row.get("alias_raw") or "").strip()
        pattern = _whole_alias_regex(alias)
        if pattern is None:
            continue
        place_id = int(row.get("place_id") or 0)
        for match in pattern.finditer(text):
            span = (match.start(), match.end())
            if _span_inside(span, occupied) or _span_inside(span, list_spans):
                continue
            occupied.append(span)
            if place_id and place_id not in seen_place_ids:
                seen_place_ids.add(place_id)
                hits.append(row)
            break
    return hits


def _priority_key(row: dict) -> tuple[int, int]:
    flags = int(row.get("flags") or 0)
    if place_has_flag(flags, PLACE_FLAG_PROMOTE):
        tier = 0
    elif place_has_flag(flags, PLACE_FLAG_AVOID):
        tier = 2
    else:
        tier = 1
    return (tier, int(row.get("place_id") or 0))


def catalog_names_for_place_edit(db_path: str, query: str) -> list[dict[str, str]]:
    """Compare typed text against catalog aliases; return agreed display names."""
    needle = (query or "").strip().casefold()
    rows = list_place_alias_search_rows(db_path, bootstrap=False)
    matches: list[dict[str, str]] = []
    seen: set[str] = set()
    for row in rows:
        display = str(row.get("display_name") or "").strip()
        alias = str(row.get("alias_raw") or "").strip()
        if not display or display.casefold() == UNKNOWN_PLACE:
            continue
        haystacks = (display.casefold(), alias.casefold())
        if needle and not any(needle in item for item in haystacks if item):
            continue
        if display in seen:
            continue
        seen.add(display)
        matches.append({"display_name": display, "matched_alias": alias or display})
    matches.sort(key=lambda item: item["display_name"].casefold())
    return matches


def pick_alias_fallback_place(db_path: str, available_text: str) -> str:
    """Whole-alias search; promoted, then neither, then avoided. Empty on miss."""
    rows = list_place_alias_search_rows(db_path)
    hits = _alias_hits_in_text(available_text, rows)
    if not hits:
        return ""
    hits.sort(key=_priority_key)
    return str(hits[0].get("display_name") or "").strip()


def retry_stated_then_alias_place(
    db_path: str,
    *,
    stored_place: str,
    available_text: str,
    position_link: str = "",
    page_text: str = "",
) -> str:
    """Applied manual-description retry: stated, then alias, then unknown."""
    stored = str(stored_place or "").strip()
    if stored and stored.lower() != UNKNOWN_PLACE:
        return stored
    available = available_text or ""
    page = page_text or ""
    stated = _extract_place_from_page_text(position_link, available)
    if not stated and page.strip():
        stated = _extract_place_from_page_text(position_link, page)
    if stated:
        return stated
    haystack = " ".join(part for part in (available.strip(), page.strip()) if part)
    fallback = pick_alias_fallback_place(db_path, haystack)
    if fallback:
        return fallback
    return UNKNOWN_PLACE


def resolve_place_after_stated_miss(
    db_path: str,
    *,
    stored_place: str,
    page_text: str,
    raw_text: str,
    position_link: str = "",
) -> str | None:
    """Return the place to store, or None to leave the stored value unchanged.

    Leftover blank stays blank when later resolution has no page text.
    Empty after ingest becomes unknown only after stated and alias both miss
    on available data that includes page text.
    """
    stored = str(stored_place or "").strip()
    if stored:
        # Already stored places stay, including unknown. Unknown is not a retry.
        return None

    page = page_text or ""
    stated = _extract_place_from_page_text(position_link, page)
    if stated:
        return stated

    available = " ".join(part for part in (raw_text or "", page) if part).strip()
    fallback = pick_alias_fallback_place(db_path, available)
    if fallback:
        return fallback

    if not page.strip():
        return None
    return UNKNOWN_PLACE
