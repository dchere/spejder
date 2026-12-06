"""Update/Generate corpus assembly and LLM prepare for ADR-0003 / ADR-0006 / ADR-0007 / ADR-0008 bootstrap blocks."""

from __future__ import annotations

import re
import time
from datetime import date, datetime, timezone
from typing import Any

from spejder.config import AppConfig
from spejder.db import get_all_applied_jobs
from spejder.managers.language_manager.detection import (
    _top_language_label,
)
from spejder.managers.language_manager.text_translation import (
    translate_text_to_english_if_needed,
)
from spejder.managers.language_manager.translation_config import (
    TRANSLATION_MODEL_SLOT_COUNT,
)
from spejder.managers.language_manager.utils import _language_checker_threshold
from spejder.parsers.cv_parser import load_cv_text
from spejder.workflows.bootstrap_blocks_progress import (
    PHASE_ASSEMBLING_CORPUS,
    PHASE_CALLING_MODEL,
    PHASE_FITTING_CONTEXT,
    PHASE_MERGING_META_COVER,
    PHASE_REVIEWING_DRAFT,
    PHASE_SCRUBBING,
    PHASE_SHAPING_OUTPUT,
    PHASE_TRANSLATING_LETTERS,
    begin_progress,
    fail_progress,
    finish_progress,
    set_progress_phase,
)
from spejder.workflows.bootstrap_blocks_si_context_fit import (
    context_fit_refuse_message,
    fit_self_introduction_accents,
    looks_like_context_overflow,
    prompt_fits_context,
)
from spejder.workflows.bootstrap_blocks_store import (
    BlockBusyError,
    clear_pending_meta_cover,
    clear_pending_reflection_report,
    last_generated_day,
    load_block_text,
    load_reflection_report,
    lock_for,
    set_pending_meta_cover,
    set_pending_reflection_report,
)
from spejder.workflows.user_portrait import (
    cv_file_path,
    render_portrait_diff_html,
)

SORRY = "Sorry — there isn’t enough data right now to say something specific."
_PRESERVE_INSTRUCTION = (
    "Preserve accurate prior wording; make minimal edits only to reflect new sources."
)


def _join_soft_notes(*parts: str) -> str:
    """Join soft-note fragments with '. '; drop empties; one trailing period."""
    cleaned = [p.strip().rstrip(".") for p in parts if (p or "").strip()]
    if not cleaned:
        return ""
    return ". ".join(cleaned) + "."


class BootstrapBlockPrepareError(RuntimeError):
    """Shared base for Self-introduction / Reflection prepare hard-fail errors."""


class SelfIntroductionPrepareError(BootstrapBlockPrepareError):
    """Self-introduction Update/Generate hard-fail (ADR-0007): no draft invent; try again / help fix."""


class ReflectionPrepareError(BootstrapBlockPrepareError):
    """Reflection Update/Generate hard-fail (ADR-0008): no invented bucket; try again / help fix."""


class ReflectionInsufficientError(RuntimeError):
    """All Reflection corpus slices empty or invalid (ADR-0008): insufficient/skip, not accept-ready."""


def _self_introduction_hard_fail_message(mode: str, detail: str) -> str:
    step = "Update" if mode == "update" else "Generate"
    return (
        f"Self-introduction {step} failed: {detail}. "
        "Saved Self-introduction is unchanged. Please try again or get help fixing."
    )


def _reflection_hard_fail_message(mode: str, detail: str) -> str:
    step = "Update" if mode == "update" else "Generate"
    return (
        f"Reflection {step} failed: {detail}. "
        "Saved Reflection is unchanged. Please try again or get help fixing."
    )


def _reflection_insufficient_message() -> str:
    return (
        "Reflection corpus insufficient: Want, feedback, and "
        "applied-position slices are all empty or invalid (skip)."
    )


def configured_voice_languages(profile: AppConfig) -> list[str]:
    langs = ["en"]
    for i in range(1, TRANSLATION_MODEL_SLOT_COUNT + 1):
        lang = str(getattr(profile, f"language_translation_source_{i}", "") or "").strip().lower()
        if lang and lang not in langs:
            langs.append(lang)
    return langs


def letter_language_for_voice(
    text: str,
    profile: AppConfig,
    job_description_language: str | None = None,
) -> str | None:
    """Detect letter language from letter text only (JD language ignored)."""
    del job_description_language  # intentional: never use JD language
    label, probability = _top_language_label(text, runtime_profile=profile)
    if not label:
        return None
    if probability < _language_checker_threshold(profile):
        return None
    allowed = set(configured_voice_languages(profile))
    if label not in allowed:
        return None
    return label


def _letter_belongs_to_voice(letter: str, lang: str, profile: AppConfig) -> bool:
    """True only when detection confidently assigns the letter to lang (no degraded include)."""
    return letter_language_for_voice(letter, profile) == lang


def _parse_job_day(row: dict) -> date | None:
    raw = str(row.get("updated_at") or "").strip()
    if not raw:
        return None
    try:
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        return datetime.fromisoformat(raw).astimezone(timezone.utc).date()
    except ValueError:
        try:
            return date.fromisoformat(raw[:10])
        except ValueError:
            return None


def _strip_employer_bound(text: str, company: str = "", title: str = "") -> str:
    out = text or ""
    if company:
        out = re.sub(re.escape(company), " ", out, flags=re.IGNORECASE)
    if title:
        out = re.sub(re.escape(title), " ", out, flags=re.IGNORECASE)
    out = re.sub(r"\b[\w.+-]+@[\w.-]+\.\w+\b", " ", out)
    out = re.sub(
        r"\b(e-?mail|phone|tel|contact|call me at)\b[:\s]*",
        " ",
        out,
        flags=re.IGNORECASE,
    )
    out = re.sub(r"\brole\s+\S+", " ", out, flags=re.IGNORECASE)
    out = re.sub(r"[^\wÀ-ÖØ-öø-ÿ]+", " ", out, flags=re.UNICODE)
    out = re.sub(r"\s+", " ", out).strip()
    return out


def _voice_letters(
    db_path: str,
    profile: AppConfig,
    lang: str,
    since_day: date | None,
) -> list[tuple[dict, str]]:
    rows = get_all_applied_jobs(db_path, limit=0)
    out: list[tuple[dict, str]] = []
    for row in rows:
        letter = str(row.get("cover_letter") or "").strip()
        if not letter:
            continue
        if since_day is not None:
            job_day = _parse_job_day(row)
            if job_day is None or job_day < since_day:
                continue
        if not _letter_belongs_to_voice(letter, lang, profile):
            continue
        cleaned = _strip_employer_bound(
            letter,
            company=str(row.get("company") or ""),
            title=str(row.get("title") or ""),
        )
        out.append((row, cleaned))
    return out


def _feedback_items(db_path: str, since_day: date | None) -> list[str]:
    rows = get_all_applied_jobs(db_path, limit=0)
    items: list[str] = []
    for row in rows:
        feedback = str(row.get("company_feedback") or "").strip()
        if not feedback:
            continue
        if since_day is not None:
            job_day = _parse_job_day(row)
            if job_day is None or job_day < since_day:
                continue
        items.append(feedback)
    return items


def _skills_have(profile: AppConfig) -> list[str]:
    return [str(s).strip() for s in (profile.user_skills or []) if str(s).strip()]


def _skills_want(profile: AppConfig) -> list[str]:
    return [
        str(s).strip()
        for s in (profile.missing_skills_suggestions or [])
        if str(s).strip()
    ]


def _cv_text(profile: AppConfig) -> str:
    return load_cv_text(cv_file_path(profile), max_chars=40000)


def _build_voice_prompt(
    *,
    prior: str,
    letters: list[str],
    preserve: bool,
    lang: str,
) -> str:
    parts = [
        f"You are extracting a reusable cover-letter voice/tone profile for language '{lang}'.",
        "Strip employer names, role-specific facts, and contacts; keep structure and phrasing.",
        "Output ONLY the voice text (no preamble).",
    ]
    if preserve:
        parts.append(_PRESERVE_INSTRUCTION)
        parts.append(f"PRIOR COMMITTED VOICE:\n{prior or '(none)'}")
    parts.append("COVER LETTER SOURCES:\n" + "\n\n---\n\n".join(letters))
    return "\n\n".join(parts)


# ADR-0006 Decision 5.3: soft scrub skips tokens shorter than this so short
# function words (I/am/to/of/a/the/with/my) are never wiped as strip tokens.
_SOFT_SCRUB_MIN_TOKEN_LEN = 5


def _extract_letter_strip_tokens(letter: str, *, company: str = "", title: str = "") -> set[str]:
    """Contact and employer-name tokens for soft scrub (not roles / titles).

    Soft scrub is hygiene only (ADR-0006): contacts + employer names. Role /
    applying-for fragments are quality-mine's job — extracting them here would
    punch mid-word holes (e.g. Lead → leadership) or strip roles from meta-cover.
    """
    del title  # roles/titles are not soft-scrub tokens
    tokens: set[str] = set()
    text = letter or ""
    if company.strip():
        tokens.add(company.strip())
    for email in re.findall(r"\b[\w.+-]+@[\w.-]+\.\w+\b", text):
        tokens.add(email)
    for match in re.finditer(
        r"(?i)(?:hiring\s+manager\s+at|dear\s[^,\n]*\bat)\s+([A-Za-z][\w.&-]*)",
        text,
    ):
        tokens.add(match.group(1))
    for match in re.finditer(
        r"(?i)(?:applying\s+for\s+\S+\s+at)\s+([A-Za-z][\w.&-]*)",
        text,
    ):
        # Employer after "applying for <role> at <employer>" — not the role fragment.
        tokens.add(match.group(1))
    return {
        t
        for t in tokens
        if t and len(t) >= _SOFT_SCRUB_MIN_TOKEN_LEN
    }


def _word_bound_scrub_token(text: str, token: str) -> str:
    """Strip ``token`` only at word boundaries (no mid-word holes in unrelated words)."""
    if not token or len(token) < _SOFT_SCRUB_MIN_TOKEN_LEN:
        return text
    return re.sub(rf"(?i)\b{re.escape(token)}\b", " ", text)


def _translate_letter_to_english(letter: str, profile: AppConfig) -> str:
    """Configured source languages → English; otherwise treat as English (keep text).

    One language decision + translate on the whole letter (Marian may chunk after
    source is known inside the helper). Do not LID or translate per line.
    """
    raw = letter or ""
    if not raw.strip():
        return ""
    return translate_text_to_english_if_needed(raw, runtime_profile=profile)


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


def _soft_scrub_contacts_employer(text: str, strip_tokens: set[str]) -> str:
    """Minimal soft scrub: contacts and employer names only (ADR-0006 Decision 5.3).

    No role-fragment / applying-for hole patterns. Min token length applied via
    ``_word_bound_scrub_token``. Same class runs on meta-cover and after the
    Self-introduction draft for Copy safety.
    """
    out = text or ""
    out = re.sub(r"\b[\w.+-]+@[\w.-]+\.\w+\b", " ", out)
    out = re.sub(
        r"\b(e-?mail|phone|tel|contact|call me at)\b[:\s]*\S*",
        " ",
        out,
        flags=re.IGNORECASE,
    )
    # Raw-letter body marker (not person-claim content).
    out = re.sub(r"\bRAW_LETTER\w*\b", " ", out, flags=re.IGNORECASE)
    for token in sorted(strip_tokens, key=len, reverse=True):
        out = _word_bound_scrub_token(out, token)
    out = re.sub(r"[ \t]+", " ", out)
    out = re.sub(r"\n{3,}", "\n\n", out)
    lines: list[str] = []
    for line in out.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not re.search(r"[\wÀ-ÖØ-öø-ÿ]", stripped, flags=re.UNICODE):
            continue
        lines.append(stripped)
    return "\n".join(lines).strip()


def _scrub_meta_cover(text: str, strip_tokens: set[str]) -> str:
    """Soft-scrub synthesized meta-cover (contacts/employer hygiene only)."""
    return _soft_scrub_contacts_employer(text, strip_tokens)


# Clause boundaries that end an applied-for title (do not consume following prose).
_APPLYING_FOR_TITLE_BOUNDARY = (
    r"at|because|where|that|which|who|when|while|since|after|before|as|if|with|"
    r"and|but|or"
)
# Short title-token run: words that are not clause boundaries (no '.' — clause end).
_APPLYING_FOR_TITLE_TOKEN = (
    rf"(?!(?:{_APPLYING_FOR_TITLE_BOUNDARY})\b)[A-Za-z][\w&/-]*"
)
_APPLYING_FOR_ROLE_SPAN = (
    rf"{_APPLYING_FOR_TITLE_TOKEN}(?:\s+{_APPLYING_FOR_TITLE_TOKEN}){{0,5}}"
)


def _strip_letter_chrome_phrases(text: str) -> str:
    """Remove letter intro / applied-for / ending / placeholder phrases in place.

    Surgical chrome spans (not whole-sentence wipes) so flattened letters that
    mix person claims with chrome still keep experience/interests/characteristics.
    Applied-for roles strip a short title-token run that stops at clause
    boundaries (at/because/where/…) — not arbitrary following prose.
    """
    out = text or ""
    out = re.sub(r"\[.*?\]", " ", out)
    out = re.sub(r"(?i)\b\w*placeholder\w*\b", " ", out)
    out = re.sub(r"(?i)\bdear\b(?:\s+\w+){0,10}\s*,?", " ", out)
    # Surgical intro spans — do not delete leading person-claim text in the sentence.
    out = re.sub(
        r"(?i)\bi open every letter\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bi am writing (?:to|because)\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bi am excited to apply\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    # Applied-for role: short title run / generic head; stop at clause boundaries.
    out = re.sub(
        rf"(?i)\bi am(?:\s+\S+){{0,4}}\s+applying for\s+(?:{_APPLYING_FOR_ROLE_SPAN})"
        r"(?:\s*[.,;:])?",
        " ",
        out,
    )
    out = re.sub(
        rf"(?i)\bapplying for\s+(?:{_APPLYING_FOR_ROLE_SPAN})(?:\s*[.,;:])?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bthank you for your consideration\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bbest regards\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(r"(?i)^\s*(?:thanks|regards)\b[^.!?\n]*[.!]?", " ", out, flags=re.M)
    out = re.sub(
        r"(?i)\b(?:e-?mail|phone|tel|contact|call me at)\b[:\s]*\S*",
        " ",
        out,
    )
    # Orphan glue after mid-sentence chrome strip (incl. leftover clause heads).
    out = re.sub(r"[ \t]{2,}", " ", out)
    out = re.sub(r" +([.,;:])", r"\1", out)
    out = re.sub(r"(?i)\bi am\s*[.,;:](?=\s|$)", " ", out)
    out = re.sub(
        rf"(?i)(?:^|(?<=[.!?]\s)|(?<=\n))\s*"
        rf"(?:{_APPLYING_FOR_TITLE_BOUNDARY})\b\s*",
        " ",
        out,
    )
    return out


def _unit_is_residual_letter_chrome(unit: str) -> bool:
    """True when a unit is empty or still pure letter chrome after phrase strip."""
    text = (unit or "").strip()
    if not text:
        return True
    if re.fullmatch(r"(?i)(?:thanks|regards|dear)[,.]?", text):
        return True
    if re.search(r"(?i)\bapplying for\b", text):
        return True
    if re.search(r"(?i)\bopen every letter\b", text):
        return True
    if re.search(r"(?i)\bthank you for your consideration\b|\bbest regards\b", text):
        return True
    return bool(
        re.search(r"\[.*?\]", text) or re.search(r"(?i)\bplaceholder\b", text)
    )


def _quality_mine_person_claims(meta_cover: str) -> str:
    """Always-on quality mine: person claims from a non-empty meta-cover (ADR-0006 5.4).

    Omits letter intros, applied-for roles, standard letter endings, and contacts.
    Keeps experience, interests, and characteristics. Distinct from ADR-0007 fit mine.
    """
    stripped = _strip_letter_chrome_phrases(meta_cover)
    kept: list[str] = []
    for unit in _merge_units(stripped):
        if _unit_is_residual_letter_chrome(unit):
            continue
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
        strip_tokens |= _extract_letter_strip_tokens(
            letter, company=company, title=title
        )
        raw_letters.append(letter)
    if not raw_letters:
        return [], strip_tokens, False, ""
    set_progress_phase("portrait", PHASE_TRANSLATING_LETTERS)
    english_letters = [
        _translate_letter_to_english(letter, profile) for letter in raw_letters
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


def _scrub_self_introduction_draft(draft: str, strip_tokens: set[str]) -> str:
    """Same soft-scrub class after SI draft for Copy safety (contacts/employer only)."""
    return _soft_scrub_contacts_employer(draft, strip_tokens)


def _strip_letter_chrome_from_draft(draft: str) -> str:
    """Drop letter-to-employer chrome from accepted Self-introduction shape."""
    stripped = _strip_letter_chrome_phrases(draft)
    kept: list[str] = []
    for unit in _merge_units(stripped):
        if _unit_is_residual_letter_chrome(unit):
            continue
        kept.append(unit)
    return "\n".join(kept).strip()


def _collapse_delimiter_and_repeat_lines(text: str) -> str:
    """Drop delimiter-joined accent stacks and endless identical opening-line repeats."""
    chunks = re.split(r"\n\s*---\s*\n", text or "")
    merged = _merge_english_letters_into_meta_cover(
        [chunk.strip() for chunk in chunks if chunk.strip()]
    )
    return merged


def _third_person_subject_to_first(text: str) -> str:
    """Convert 'the applicant/candidate <verb>s' → 'I <verb>' (builds → build)."""
    out = re.sub(
        r"(?i)\bthe (?:applicant|candidate)\s+(\w+?)s\b",
        lambda m: f"I {m.group(1)}",
        text,
    )
    out = re.sub(r"(?i)\bthe applicant\b", "I", out)
    out = re.sub(r"(?i)\bthe candidate\b", "I", out)
    return out


def _enforce_self_introduction_shape(
    draft: str,
    strip_tokens: set[str],
    *,
    mode: str,
) -> str:
    """Drop role/employer headings; scrub leaks; convert third-person labels.

    Also collapses delimiter-joined accent dumps and endless identical opening lines
    into English first-person free prose. Empty or heading-only after enforcement
    is a real failure (no invented filler).
    """
    lines: list[str] = []
    for line in (draft or "").splitlines():
        stripped = line.strip()
        if re.match(r"^#+\s*", stripped):
            continue
        if stripped and any(tok.lower() == stripped.lower() for tok in strip_tokens):
            continue
        lines.append(line)
    text = "\n".join(lines).strip()
    text = _collapse_delimiter_and_repeat_lines(text)
    text = _scrub_self_introduction_draft(text, strip_tokens)
    text = _strip_letter_chrome_from_draft(text)
    text = _third_person_subject_to_first(text).strip()
    if not text:
        raise SelfIntroductionPrepareError(
            _self_introduction_hard_fail_message(
                mode,
                "the model returned empty or heading-only text after removing "
                "role/employer headings and letter leaks",
            )
        )
    return text


def _build_self_introduction_prompt(
    *,
    prior: str,
    cv_text: str,
    have: list[str],
    accents: list[str],
    preserve: bool,
) -> str:
    parts = [
        "You are writing an English Self-introduction.",
        "Purpose: paste into an external AI chat to bootstrap a cover letter. "
        "Spejder does not write the letter.",
        "Usable as chat context (soft length cue only; do not impose a fixed limit).",
        "Maximum-wide for any position; no role-conditioned sections; not role-specific.",
        "Exclusions: not Want skills, without feedback, without raw letters; "
        "letter accents only as processed themes.",
        "Credibility: CV and Have outrank letter accents; when they conflict, "
        "prefer CV/Have over accents.",
        "Write in first-person free prose.",
        "Do not write a letter-to-employer form or a cover letter to an employer.",
        "Do not include standard letter endings/chrome (thanks, regards, sign-offs).",
        "Do not use placeholders.",
        "Output ONLY the updated text (no preamble).",
    ]
    if preserve:
        parts.append(_PRESERVE_INSTRUCTION)
        parts.append(f"PRIOR COMMITTED SELF-INTRODUCTION:\n{prior or '(none)'}")
    if cv_text.strip():
        parts.append(f"CV TEXT:\n{cv_text.strip()}")
    if have:
        parts.append("SKILLS I HAVE (all):\n" + "\n".join(f"- {s}" for s in have))
    if accents:
        parts.append(
            "PROCESSED LETTER ACCENTS:\n" + "\n\n---\n\n".join(accents)
        )
    return "\n\n".join(parts)


def _applied_position_items(db_path: str, since_day: date | None) -> list[str]:
    """Applied-position analysis seeds (title + description), day-filtered when since_day set."""
    rows = get_all_applied_jobs(db_path, limit=0)
    items: list[str] = []
    for row in rows:
        title = str(row.get("title") or "").strip()
        description = str(row.get("description") or "").strip()
        if not title and not description:
            continue
        if since_day is not None:
            job_day = _parse_job_day(row)
            if job_day is None or job_day < since_day:
                continue
        # Skip pure feedback-only rows without applied-position analysis text.
        if description.startswith("Applied position analysis") or title:
            chunk = f"{title}: {description}".strip(": ")
            if chunk.strip():
                items.append(chunk)
    return items


def _interest_counts_from_sources(
    want: list[str],
    feedback: list[str],
    applied: list[str],
    *,
    base: dict[str, int] | None = None,
) -> dict[str, int]:
    counts: dict[str, int] = dict(base or {})
    for fb in feedback:
        for match in re.finditer(r"(?i)interest:\s*([A-Za-z][\w-]*)", fb):
            key = match.group(1).strip().lower()
            counts[key] = counts.get(key, 0) + 1
    for item in applied:
        lower = item.lower()
        if "platform" in lower:
            counts["platforms"] = counts.get("platforms", 0) + 1
        if "backend" in lower:
            counts["backends"] = counts.get("backends", 0) + 1
        if "observability" in lower:
            counts["observability"] = counts.get("observability", 0) + 1
    # Want skills contribute as growth interest areas when no other signal yet.
    for skill in want:
        key = str(skill).strip().lower()
        if not key:
            continue
        if key not in counts:
            counts[key] = counts.get(key, 0) + 1
    return counts


def _parse_report_counts(report: str) -> dict[str, int]:
    counts: dict[str, int] = {}
    for match in re.finditer(
        r"(?i)interest_area\s+(\S+)\s+count\s*=\s*(\d+)",
        report or "",
    ):
        counts[match.group(1).strip().lower()] = int(match.group(2))
    return counts


def _format_reflection_report(counts: dict[str, int]) -> str:
    lines = ["TECHNICAL ANALYSIS REPORT"]
    for area in sorted(counts.keys()):
        lines.append(f"interest_area {area} count={counts[area]}")
    return "\n".join(lines) + "\n"


def _visible_reflection_from_report(report: str) -> str:
    """Structured visible Reflection shaped by report counts — not a tally dump.

    Empty counts → empty string (caller hard-fails or insufficient/skips; never invent
    a synthetic ``general`` bucket).
    """
    counts = _parse_report_counts(report)
    if not counts:
        return ""
    parts: list[str] = []
    for area, count in counts.items():
        parts.append(f"## {area}")
        parts.append(
            f"Interest in {area} shows up across recent applications and feedback "
            f"({count} signal{'s' if count != 1 else ''}). "
            f"I am reflecting on how {area} fits my growth path."
        )
    return "\n\n".join(parts) + "\n"


def _build_reflection_prompt(
    *,
    report: str,
    want: list[str],
    feedback: list[str],
    applied: list[str],
    mode: str,
) -> str:
    parts = [
        "You are analyzing Reflection corpus into a technical interest-area report.",
        "Corpus is Want skills, feedback, and applied-position analysis "
        "(not CV, not Have, not Self-introduction).",
        "Report interest_area counts drive visible structure; do not dump tallies alone.",
    ]
    if mode == "update":
        parts.append(
            "Update mode: prior report plus delta since last successful accept "
            "(status re-entry allowed as low noise)."
        )
        parts.append(f"PRIOR TECHNICAL ANALYSIS REPORT:\n{report or '(none)'}")
    else:
        parts.append(
            "Generate mode: full recount into a new report from the applicable corpus."
        )
        if report.strip():
            parts.append(f"REBUILT TECHNICAL ANALYSIS REPORT:\n{report}")
    if want:
        parts.append("WANT SKILLS:\n" + "\n".join(f"- {s}" for s in want))
    if feedback:
        parts.append("FEEDBACK:\n" + "\n".join(f"- {f}" for f in feedback))
    if applied:
        parts.append(
            "APPLIED-POSITION ANALYSIS:\n" + "\n".join(f"- {a}" for a in applied)
        )
    parts.append("Output brief analysis notes only (full recount; do not edit prior visible Reflection in place).")
    return "\n\n".join(parts)


def _run_llm(llm: Any, prompt: str, profile: AppConfig) -> str:
    max_tokens = max(256, int(getattr(profile, "portrait_max_tokens", None) or 1200))
    draft = llm.generate(prompt, max_tokens=max_tokens)
    return (draft or "").strip()


def _prepare_voice(
    block_id: str,
    db_path: str,
    profile: AppConfig,
    llm: Any,
    *,
    mode: str,
) -> dict[str, Any]:
    lang = block_id.split(":", 1)[1].strip().lower()
    prior = load_block_text(block_id, profile)
    since = last_generated_day(block_id, profile) if mode == "update" else None
    set_progress_phase(block_id, PHASE_ASSEMBLING_CORPUS)
    pairs = _voice_letters(db_path, profile, lang, since)
    # Insufficient = no letters in set, or nothing left after strip (no char-count floor).
    usable = [text for _, text in pairs if text.strip()]
    if not usable:
        draft = SORRY
        return {
            "draft": draft,
            "committed": prior,
            "diff_html": render_portrait_diff_html(prior, draft),
        }
    preserve = mode == "update"
    prompt = _build_voice_prompt(
        prior=prior,
        letters=usable,
        preserve=preserve,
        lang=lang,
    )
    set_progress_phase(block_id, PHASE_CALLING_MODEL)
    draft = _run_llm(llm, prompt, profile)
    set_progress_phase(block_id, PHASE_REVIEWING_DRAFT)
    return {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }


def _prepare_self_introduction(
    db_path: str,
    profile: AppConfig,
    llm: Any,
    *,
    mode: str,
) -> dict[str, Any]:
    """Self-introduction: CV + Have + processed letter accents (day-filtered on Update)."""
    clear_pending_meta_cover(profile)
    prior = load_block_text("portrait", profile)
    since = last_generated_day("portrait", profile) if mode == "update" else None
    accents, strip_tokens, had_letters_before_prep, meta_cover = _letter_accents(
        db_path, since, profile
    )
    # Persist post–soft-scrub meta-cover (not the mined accent feed) for later Update.
    if meta_cover.strip():
        set_pending_meta_cover(profile, meta_cover)
    # ADR-0006 S3 Empty: letters present but prep/mine emptied accents → omit accents
    # and continue on CV/Have (not whole-call refuse). Distinct from ADR-0007 Empty
    # (no non-empty letters before prep: had_letters_before_prep False).
    soft_note = ""
    if had_letters_before_prep and not accents:
        soft_note = (
            "Letter accents were skipped after prep; continuing on CV and Have."
        )
    cv_text = _cv_text(profile)
    have = _skills_have(profile)
    preserve = mode == "update"
    set_progress_phase("portrait", PHASE_FITTING_CONTEXT)
    accents, fit_note = fit_self_introduction_accents(
        accents=accents,
        prior=prior,
        cv_text=cv_text,
        have=have,
        preserve=preserve,
        profile=profile,
        mode=mode,
        build_prompt=_build_self_introduction_prompt,
        prepare_error=SelfIntroductionPrepareError,
    )
    if fit_note:
        soft_note = _join_soft_notes(soft_note, fit_note)
    prompt = _build_self_introduction_prompt(
        prior=prior,
        cv_text=cv_text,
        have=have,
        accents=accents,
        preserve=preserve,
    )
    try:
        set_progress_phase("portrait", PHASE_CALLING_MODEL)
        raw = _run_llm(llm, prompt, profile)
    except Exception as exc:
        leftover_prompt = _build_self_introduction_prompt(
            prior=prior,
            cv_text=cv_text,
            have=have,
            accents=[],
            preserve=preserve,
        )
        leftover_fits = prompt_fits_context(leftover_prompt, profile)
        if looks_like_context_overflow(exc):
            # Decision 4 / S2 Success: accents remain and leftover fits → drop and retry.
            if accents and leftover_fits:
                accents = []
                drop_note = (
                    "Accents were dropped for context fit; continuing on CV and Have"
                )
                soft_note = _join_soft_notes(soft_note, drop_note)
                prompt = leftover_prompt
                try:
                    set_progress_phase("portrait", PHASE_CALLING_MODEL)
                    raw = _run_llm(llm, prompt, profile)
                except Exception as retry_exc:
                    # Accents now at zero; overflow → Decision 6 refuse.
                    if looks_like_context_overflow(retry_exc):
                        raise SelfIntroductionPrepareError(
                            context_fit_refuse_message(cv_text=cv_text, mode=mode)
                        ) from retry_exc
                    raise SelfIntroductionPrepareError(
                        _self_introduction_hard_fail_message(
                            mode, str(retry_exc) or type(retry_exc).__name__
                        )
                    ) from retry_exc
            else:
                # Accents already at zero and/or leftover won't fit → Decision 6.
                raise SelfIntroductionPrepareError(
                    context_fit_refuse_message(cv_text=cv_text, mode=mode)
                ) from exc
        else:
            # Other model/system fail → hard-fail cue; do not invent draft text.
            raise SelfIntroductionPrepareError(
                _self_introduction_hard_fail_message(
                    mode, str(exc) or type(exc).__name__
                )
            ) from exc
    set_progress_phase("portrait", PHASE_REVIEWING_DRAFT)
    draft = _enforce_self_introduction_shape(raw, strip_tokens, mode=mode)
    result: dict[str, Any] = {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }
    if soft_note:
        result["soft_note"] = soft_note
    return result


def _prepare_reflection(
    db_path: str,
    profile: AppConfig,
    llm: Any,
    *,
    mode: str,
) -> dict[str, Any]:
    """Reflection: Want + feedback + applied-position analysis → report → visible text.

    ADR-0008: never invent a synthetic interest bucket. All slices empty or
    invalid (no interest signals) → insufficient/skip (not accept-ready).
    Unusable model/system result with usable corpus remaining → hard-fail
    (committed / report / date unchanged).
    """
    clear_pending_reflection_report(profile)
    prior = load_block_text("reflection", profile)
    since = last_generated_day("reflection", profile) if mode == "update" else None
    set_progress_phase("reflection", PHASE_ASSEMBLING_CORPUS)
    want = _skills_want(profile)
    feedback = _feedback_items(db_path, since)
    applied = _applied_position_items(db_path, since)
    # Interest signals from current corpus slices only (not prior report).
    # Empty or invalid (no signal) for every slice → Decision 4 insufficient.
    slice_counts = _interest_counts_from_sources(want, feedback, applied, base=None)
    if not slice_counts:
        raise ReflectionInsufficientError(_reflection_insufficient_message())
    prior_report = load_reflection_report(profile) if mode == "update" else ""
    if mode == "update":
        counts = _interest_counts_from_sources(
            want,
            feedback,
            applied,
            base=_parse_report_counts(prior_report),
        )
    else:
        counts = dict(slice_counts)
    report = _format_reflection_report(counts)
    prompt = _build_reflection_prompt(
        report=prior_report if mode == "update" else report,
        want=want,
        feedback=feedback,
        applied=applied,
        mode=mode,
    )
    if mode == "update":
        prompt = prompt + "\n\nUPDATED TECHNICAL ANALYSIS REPORT:\n" + report
    try:
        set_progress_phase("reflection", PHASE_CALLING_MODEL)
        notes = _run_llm(llm, prompt, profile)
    except Exception as exc:
        # ADR-0008: model/system fail → hard-fail cue; do not invent a bucket.
        raise ReflectionPrepareError(
            _reflection_hard_fail_message(mode, str(exc) or type(exc).__name__)
        ) from exc
    if not (notes or "").strip():
        raise ReflectionPrepareError(
            _reflection_hard_fail_message(
                mode,
                "the model returned empty or unusable analysis notes",
            )
        )
    set_progress_phase("reflection", PHASE_SHAPING_OUTPUT)
    draft = _visible_reflection_from_report(report)
    if not draft.strip():
        raise ReflectionPrepareError(
            _reflection_hard_fail_message(
                mode,
                "visible Reflection was empty after report shaping",
            )
        )
    set_pending_reflection_report(profile, report)
    return {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }


def prepare(block_id: str, db_path: str, profile: AppConfig, llm: Any, mode: str) -> dict[str, Any]:
    lock = lock_for(block_id)
    if not lock.acquire(blocking=False):
        raise BlockBusyError(f"block {block_id} busy: update/generate already in progress")
    begin_progress(block_id, profile)
    started = time.monotonic()
    # Track outcome so BaseException (e.g. interrupt) cannot leave in_progress stuck
    # after the busy lock is released.
    outcome = "pending"
    fail_msg = ""
    try:
        try:
            if block_id.startswith("voice:"):
                result = _prepare_voice(block_id, db_path, profile, llm, mode=mode)
            elif block_id == "portrait":
                result = _prepare_self_introduction(db_path, profile, llm, mode=mode)
            elif block_id == "reflection":
                result = _prepare_reflection(db_path, profile, llm, mode=mode)
            else:
                raise ValueError(f"unknown block_id: {block_id}")
        except Exception as exc:
            outcome = "fail"
            fail_msg = str(exc)
            raise
        outcome = "ok"
        return result
    finally:
        if outcome == "ok":
            finish_progress(block_id, profile, elapsed=time.monotonic() - started)
        else:
            fail_progress(block_id, profile, fail_msg or "prepare interrupted")
        lock.release()
