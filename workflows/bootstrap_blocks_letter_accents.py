"""Letter-accent pipeline for Self-introduction prepare (ADR-0006).

Order: translate → merge → soft scrub → always quality-mine when meta-cover
is non-empty. Accents omitted from the write when prep/mine leave nothing usable.
"""

from __future__ import annotations

import re
from datetime import date

from spejder.config import AppConfig
from spejder.db import get_all_applied_jobs
from spejder.managers.language_manager import text_translation as _text_translation
from spejder.workflows.bootstrap_blocks_progress import (
    PHASE_MERGING_META_COVER,
    PHASE_SCRUBBING,
    PHASE_TRANSLATING_LETTERS,
    set_progress_phase,
)
from spejder.workflows.bootstrap_blocks_quality_mine import (
    _quality_mine_person_claims,
)
from spejder.workflows.bootstrap_blocks_scrub import (
    _extract_letter_strip_tokens,
    _scrub_meta_cover,
)


def _translate_letter_to_english(letter: str, profile: AppConfig) -> str:
    """Configured source languages → English; otherwise treat as English (keep text).

    One language decision + translate on the whole letter (Marian may chunk after
    source is known inside the helper). Do not LID or translate per line.
    """
    raw = letter or ""
    if not raw.strip():
        return ""
    # Module-attribute lookup so definition-site patches (ADR-0006) still apply.
    return _text_translation.translate_text_to_english_if_needed(raw, runtime_profile=profile)


def _merge_units(text: str) -> list[str]:
    """Sentence/phrase units for merge dedupe (works after whitespace flatten)."""
    units: list[str] = []
    for line in (text or "").splitlines():
        stripped = re.sub(r"[ \t]+", " ", line).strip()
        if not stripped:
            continue
        parts = re.split(r"(?<=[.!?])\s+", stripped)
        for part in parts:
            unit = part.strip()
            if unit:
                units.append(unit)
    if units:
        return units
    collapsed = re.sub(r"[ \t]+", " ", (text or "")).strip()
    return [collapsed] if collapsed else []


def _merge_english_letters_into_meta_cover(english_letters: list[str]) -> str:
    """Fold English letters one-by-one; drop common phrase accumulation; keep uniques.

    Dedupes at sentence/phrase granularity so stock openings still collapse when
    translate flattens each letter into a single line that differs only by uniques.
    """
    seen: set[str] = set()
    kept: list[str] = []
    for letter in english_letters:
        for unit in _merge_units(letter):
            key = unit.lower()
            if key in seen:
                continue
            seen.add(key)
            kept.append(unit)
    return "\n".join(kept).strip()


def _letter_accents(
    db_path: str,
    since_day: date | None,
    profile: AppConfig,
) -> tuple[list[str], set[str], bool, str]:
    """Translate → merge → soft scrub → always quality-mine letter accents.

    Returns ``(accents, strip_tokens, had_nonempty_letters_before_prep, meta_cover)``.
    Accents is empty or a single-element list with the quality-mined person-claims feed.
    ``meta_cover`` is the post–soft-scrub synthesized letter (may be empty).
    """
    # Day-window helper stays on prepare; lazy import avoids a load cycle.
    from spejder.workflows.bootstrap_blocks_prepare import _parse_job_day

    rows = get_all_applied_jobs(db_path, limit=0)
    raw_letters: list[str] = []
    strip_tokens: set[str] = set()
    for row in rows:
        letter = str(row.get("cover_letter") or "").strip()
        if not letter:
            continue
        if since_day is not None:
            job_day = _parse_job_day(row)
            if job_day is None or job_day < since_day:
                continue
        company = str(row.get("company") or "")
        title = str(row.get("title") or "")
        strip_tokens |= _extract_letter_strip_tokens(letter, company=company, title=title)
        raw_letters.append(letter)
    if not raw_letters:
        return [], strip_tokens, False, ""
    set_progress_phase("portrait", PHASE_TRANSLATING_LETTERS)
    # Call through prepare so ADR-0010 can patch prepare._translate_letter_to_english.
    from spejder.workflows import bootstrap_blocks_prepare as _prepare_mod

    english_letters = [
        _prepare_mod._translate_letter_to_english(letter, profile) for letter in raw_letters
    ]
    english_letters = [text for text in english_letters if (text or "").strip()]
    set_progress_phase("portrait", PHASE_MERGING_META_COVER)
    merged = _merge_english_letters_into_meta_cover(english_letters)
    set_progress_phase("portrait", PHASE_SCRUBBING)
    meta_cover = _scrub_meta_cover(merged, strip_tokens)
    if not meta_cover.strip():
        return [], strip_tokens, True, ""
    mined = _quality_mine_person_claims(meta_cover)
    if not mined.strip():
        return [], strip_tokens, True, meta_cover
    return [mined], strip_tokens, True, meta_cover
