"""Stated-place capture from fetched page text (ADR-0018)."""

from __future__ import annotations

import re

_STATED_PLACE_LABEL_RE = re.compile(
    r"(?:Job Location(?:\s*\(Short\))?|Arbejdssted|Kontorlokation(?:\(er\))?)\s*:\s*",
    flags=re.IGNORECASE,
)
_STATED_PLACE_STOP_RE = re.compile(
    r"(?:"
    r"\s+Employment Type\s*:"
    r"|\s+Ansættelsestype\s*:"
    r"|\s+Job Title\s*:"
    r"|\s+Req ID\s*:"
    r"|\s+Segment\s*:"
    r"|\s+(?:Arbejdssted|Kontorlokation(?:\(er\))?|Job Location(?:\s*\(Short\))?)\s*:"
    r"|\s+Apply(?:\s+now|\s+here)?\b"
    r"|\s+Full(?:\s+|-)time\b"
    r"|\s+Part(?:\s+|-)time\b"
    r"|\s+Fuldtid\b"
    r"|\s+Deltid\b"
    r"|\s+We use cookies\b"
    r"|\s+Vi søger\b"
    r"|\s+Om jobbet\b"
    r"|\s+Om stillingen\b"
    r"|\s+Om os\b"
    r")",
    flags=re.IGNORECASE,
)
_STATED_PLACE_SENTENCE_RE = re.compile(r"\.\s+")
_STATED_PLACE_ABBREV_TOKEN_RE = re.compile(r"([^\W\d_]+)$")
_STATED_PLACE_ABBREV_END_RE = re.compile(
    r"(?:^|[\s.])[^\W\d_]{1,2}\.$",
    flags=re.IGNORECASE,
)
_STATED_PLACE_NUMBERED_STREET_ST_RE = re.compile(r"\d.+\s+St$", flags=re.IGNORECASE)
_STATED_PLACE_DC_RE = re.compile(r"(?:^|[\s.])D\.C$", flags=re.IGNORECASE)
# After an abbreviated place, a sentence starter means the page continued with prose.
_STATED_PLACE_PROSE_START = frozenset(
    [
        "the", "this", "that", "these", "those", "a", "an", "we", "our", "you",
        "your", "they", "their", "it", "its", "please", "apply", "here", "now",
        "in", "on", "at", "by", "for", "to", "of", "and", "or", "but", "if",
        "when", "while", "after", "before", "about", "from", "with", "as", "is",
        "are", "was", "were", "be", "been", "full", "part", "vi", "om", "fuldtid",
        "deltid", "og", "en", "et", "den", "det", "de",
    ]
)
# Lowercase particles that belong to a stated place (`in Penwith`, `og omegn`).
_STATED_PLACE_PARTICLES = frozenset(
    ["in", "on", "upon", "of", "og", "ved", "de", "la", "le", "du", "am", "på", "af", "i"]
)
_STATED_PLACE_POSTING_TAIL = frozenset(
    [
        "parking", "available", "nearby", "join", "team", "hybrid", "role", "open",
        "remote", "office", "downtown", "careers", "page", "software", "engineer",
    ]
)


def _strip_stated_place_edges(text: str) -> str:
    stripped = (text or "").strip(" -|,;").lstrip(".")
    if stripped.endswith(".") and _STATED_PLACE_ABBREV_END_RE.search(stripped):
        return stripped.strip()
    return stripped.strip(".").strip()


def _stated_place_word_letters(token: str) -> str:
    return "".join(ch for ch in (token or "") if ch.isalpha())


def _stated_place_is_dotted_abbrev(part: str) -> bool:
    """True for a 1–3 letter abbreviated token such as `a.` or `St.`."""
    letters = _stated_place_word_letters(part)
    return bool((part or "").endswith(".") and 1 <= len(letters) <= 3)


def _stated_place_first_sentence(rest: str) -> str:
    text = rest or ""
    match = _STATED_PLACE_SENTENCE_RE.search(text)
    if match:
        text = text[: match.start()]
    stop = _STATED_PLACE_STOP_RE.search(text)
    if stop:
        text = text[: stop.start()]
    return text.strip(" ,;:")


def _stated_place_tail_ok(letters: str) -> bool:
    folded = letters.casefold()
    if folded in _STATED_PLACE_POSTING_TAIL:
        return False
    return not (
        folded in _STATED_PLACE_PROSE_START and folded not in _STATED_PLACE_PARTICLES
    )


def _stated_place_consume_continuation(parts: list[str]) -> int:
    """Count leading tokens that continue a stated place, or 0 when none do."""
    if not parts:
        return 0
    first = _stated_place_word_letters(parts[0])
    if not first:
        return 0
    if len(first) == 1:
        return 1
    if not first[0].isupper() or not _stated_place_tail_ok(first):
        return 0
    index = 1
    extra_caps = 0
    while index < len(parts):
        letters = _stated_place_word_letters(parts[index])
        if not letters:
            break
        folded = letters.casefold()
        if folded in _STATED_PLACE_PARTICLES:
            if index + 1 >= len(parts):
                break
            tail = _stated_place_word_letters(parts[index + 1])
            if not tail or not _stated_place_tail_ok(tail):
                break
            index += 2
            continue
        if extra_caps == 0 and letters[0].isupper() and _stated_place_tail_ok(letters):
            extra_caps = 1
            index += 1
            continue
        break
    return index


def _stated_place_rest_is_place(rest: str) -> bool:
    """True when the text after an abbreviation period starts as the stated place."""
    return _stated_place_consume_continuation(_stated_place_first_sentence(rest).split()) > 0


def _stated_place_trim_posting(text: str) -> str:
    """Drop posting prose that follows a captured stated place."""
    parts = (text or "").split()
    if not parts:
        return text
    kept: list[str] = []
    expect_tail = False
    for part in parts:
        letters = _stated_place_word_letters(part)
        folded = letters.casefold()
        if expect_tail:
            kept.append(part)
            expect_tail = False
            continue
        if kept and folded in _STATED_PLACE_PARTICLES:
            kept.append(part)
            expect_tail = True
            continue
        # Dotted `a.` is a place abbreviation (`Frankfurt a. Main`), not the English article.
        if kept and _stated_place_is_dotted_abbrev(part):
            kept.append(part)
            continue
        if kept and letters and (
            folded in _STATED_PLACE_POSTING_TAIL
            or (
                folded in _STATED_PLACE_PROSE_START
                and folded not in _STATED_PLACE_PARTICLES
            )
        ):
            break
        kept.append(part)
    if expect_tail and kept:
        kept.pop()
    return " ".join(kept)


def _stated_place_abbrev_continues(token: str, rest: str, before: str) -> bool:
    nxt = (rest or "").lstrip()
    if not nxt or not nxt[0].isalpha():
        return False
    if not (1 <= len(token) <= 3):
        return False
    if token.casefold() == "st" and _STATED_PLACE_NUMBERED_STREET_ST_RE.search(before):
        return False
    if token.casefold() == "c" and _STATED_PLACE_DC_RE.search(before):
        return False
    return _stated_place_rest_is_place(nxt)


def _stated_place_rest_is_slash_office(rest: str) -> bool:
    """True when the text after a period continues as another stated office."""
    return (rest or "").lstrip().startswith("/")


def _stated_place_sentence_cut(text: str) -> int | None:
    """Return the end index of a sentence-break stop, or None when capture continues."""
    for match in _STATED_PLACE_SENTENCE_RE.finditer(text):
        before = text[: match.start()]
        token_match = _STATED_PLACE_ABBREV_TOKEN_RE.search(before)
        token = token_match.group(1) if token_match else ""
        rest = text[match.end() :]
        # `St. / Fort St. John` is one multi-office stated string, not a sentence end.
        if _stated_place_rest_is_slash_office(rest):
            continue
        if 1 <= len(token) <= 3:
            if _stated_place_abbrev_continues(token, rest, before):
                continue
            if len(token) <= 2:
                # Abbreviation-final period stays in the stated place (Washington D.C.).
                return match.start() + 1
            return match.start()
        return match.start()
    return None


def _stated_place_value(raw_value: str) -> str:
    text = " ".join((raw_value or "").split()).strip()
    if not text:
        return ""
    stop = _STATED_PLACE_STOP_RE.search(text)
    if stop:
        text = text[: stop.start()].strip()
    sentence_cut = _stated_place_sentence_cut(text)
    if sentence_cut is not None:
        text = text[:sentence_cut].strip()
    text = _stated_place_trim_posting(text)
    return _strip_stated_place_edges(text)[:180]


def _stated_place_from_collapsed(text: str) -> str:
    match = _STATED_PLACE_LABEL_RE.search(text)
    if not match:
        return ""
    return _stated_place_value(text[match.end() :])


def _extract_place_from_page_text(position_link: str, page_text: str) -> str:
    """Stated place from page labels (ADR-0018). Host is unused; labels are enough."""
    del position_link
    source = page_text or ""
    if not source.strip():
        return ""

    if "\n" in source:
        for line in source.splitlines():
            collapsed_line = " ".join(line.split())
            stated = _stated_place_from_collapsed(collapsed_line)
            if stated:
                return stated

    return _stated_place_from_collapsed(" ".join(source.split()))
