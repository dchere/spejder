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


def _extract_letter_strip_tokens(letter: str, *, company: str = "", title: str = "") -> set[str]:
    """Employer / contact / role tokens to strip from prep feed and final Copy."""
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
        r"(?i)(?:applying\s+for|role)\s+([A-Za-z][\w-]*)",
        text,
    ):
        tokens.add(match.group(1))
    for match in re.finditer(
        r"(?i)(?:applying\s+for\s+\S+\s+at)\s+([A-Za-z][\w.&-]*)",
        text,
    ):
        tokens.add(match.group(1))
    # Job title only when the letter actually names it (avoid scrubbing generic titles).
    if title.strip() and re.search(rf"(?i)\b{re.escape(title.strip())}\b", text):
        tokens.add(title.strip())
    return {t for t in tokens if t}


def _word_bound_scrub_token(text: str, token: str) -> str:
    """Strip ``token`` only at word boundaries (no mid-word holes in unrelated words)."""
    if not token:
        return text
    return re.sub(rf"(?i)\b{re.escape(token)}\b", " ", text)


def _translate_letter_to_english(letter: str, profile: AppConfig) -> str:
    """Configured source languages → English; otherwise treat as English (keep text).

    Translate per line and rejoin so ``normalize_translation_text`` (which flattens
    whitespace) cannot collapse the whole letter into one undedupeable line.
    """
    raw = letter or ""
    if not raw.strip():
        return ""
    lines = raw.splitlines()
    if len(lines) <= 1:
        return translate_text_to_english_if_needed(raw, runtime_profile=profile)
    translated: list[str] = []
    for line in lines:
        if not line.strip():
            translated.append("")
            continue
        translated.append(
            translate_text_to_english_if_needed(line, runtime_profile=profile)
        )
    return "\n".join(translated)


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


def _scrub_meta_cover(text: str, strip_tokens: set[str]) -> str:
    """Scrub contacts/employer/role from synthesized meta-cover (word-bound; no delimiter dump)."""
    out = text or ""
    out = re.sub(r"\b[\w.+-]+@[\w.-]+\.\w+\b", " ", out)
    out = re.sub(
        r"\b(e-?mail|phone|tel|contact|call me at)\b[:\s]*\S*",
        " ",
        out,
        flags=re.IGNORECASE,
    )
    # Salutation phrase only — not the whole line (translation may flatten newlines).
    out = re.sub(
        r"(?i)\bdear\b(?:\s+\w+){0,8}\s*,",
        " ",
        out,
    )
    out = re.sub(r"\bRAW_LETTER\w*\b", " ", out, flags=re.IGNORECASE)
    # Drop "I am applying for <role>" as a unit before token scrub (avoids lone "I am").
    out = re.sub(r"(?i)\bi am applying for\s+\S+", " ", out)
    for token in sorted(strip_tokens, key=len, reverse=True):
        out = _word_bound_scrub_token(out, token)
    out = re.sub(r"(?i)\bapplying for\b\s*[.,]?", " ", out)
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


def _letter_accents(
    db_path: str,
    since_day: date | None,
    profile: AppConfig,
) -> tuple[list[str], set[str], bool]:
    """Translate → merge → scrub letter accents.

    Returns ``(accents, strip_tokens, had_nonempty_letters_before_prep)``.
    Accents is empty or a single-element list with the pruned meta-cover.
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
        return [], strip_tokens, False
    set_progress_phase("portrait", PHASE_TRANSLATING_LETTERS)
    english_letters = [
        _translate_letter_to_english(letter, profile) for letter in raw_letters
    ]
    english_letters = [text for text in english_letters if (text or "").strip()]
    set_progress_phase("portrait", PHASE_MERGING_META_COVER)
    merged = _merge_english_letters_into_meta_cover(english_letters)
    set_progress_phase("portrait", PHASE_SCRUBBING)
    scrubbed = _scrub_meta_cover(merged, strip_tokens)
    if not scrubbed.strip():
        return [], strip_tokens, True
    return [scrubbed], strip_tokens, True


def _scrub_self_introduction_draft(draft: str, strip_tokens: set[str]) -> str:
    """Remove employer, contact, and role strings from accepted Self-introduction text."""
    out = draft or ""
    out = re.sub(r"\b[\w.+-]+@[\w.-]+\.\w+\b", " ", out)
    for token in sorted(strip_tokens, key=len, reverse=True):
        out = _word_bound_scrub_token(out, token)
    out = re.sub(r"[ \t]+", " ", out)
    out = re.sub(r"\n{3,}", "\n\n", out).strip()
    return out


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
    accents, strip_tokens, had_letters_before_prep = _letter_accents(
        db_path, since, profile
    )
    # ADR-0006 residual hard refuse: letters present before prep but prep emptied them.
    # Distinct from ADR-0007 empty-before-prep slice skip (had_letters_before_prep False).
    if had_letters_before_prep and not accents:
        raise SelfIntroductionPrepareError(
            _self_introduction_hard_fail_message(
                mode,
                "letter-accent prep left nothing usable after translate, merge, and scrub",
            )
        )
    if accents:
        set_pending_meta_cover(profile, accents[0])
    cv_text = _cv_text(profile)
    have = _skills_have(profile)
    preserve = mode == "update"
    set_progress_phase("portrait", PHASE_FITTING_CONTEXT)
    accents, soft_note = fit_self_introduction_accents(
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
                soft_note = (
                    f"{soft_note.rstrip('.')} {drop_note}."
                    if soft_note
                    else f"{drop_note}."
                )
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
