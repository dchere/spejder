"""Update/Generate corpus assembly and LLM prepare for ADR-0003 / ADR-0006 / ADR-0007 / ADR-0008 bootstrap blocks."""

from __future__ import annotations

import os
import re
import time
from datetime import date, datetime, timezone
from typing import Any

from spejder.config import AppConfig
from spejder.db import get_all_applied_jobs
from spejder.managers.language_manager.detection import (
    _top_language_label,
)
from spejder.managers.language_manager.translation_config import (
    TRANSLATION_MODEL_SLOT_COUNT,
)
from spejder.managers.language_manager.utils import _language_checker_threshold
from spejder.parsers.cv_parser import load_cv_text
from spejder.workflows.bootstrap_blocks_letter_accents import (
    _letter_accents,
    _merge_english_letters_into_meta_cover,
    _merge_units,
    _translate_letter_to_english,  # noqa: F401 — ADR-0010 patches this prepare seam
)
from spejder.workflows.bootstrap_blocks_progress import (
    PHASE_ASSEMBLING_CORPUS,
    PHASE_CALLING_MODEL,
    PHASE_FITTING_CONTEXT,
    PHASE_REVIEWING_DRAFT,
    PHASE_SHAPING_OUTPUT,
    begin_progress,
    fail_progress,
    finish_progress,
    set_progress_phase,
)
from spejder.workflows.bootstrap_blocks_quality_mine import (
    _strip_letter_chrome_phrases,
    _unit_is_residual_letter_chrome,
)
from spejder.workflows.bootstrap_blocks_reflection_context_fit import (
    fit_reflection_corpus,
    reflection_context_fit_refuse_message,
)
from spejder.workflows.bootstrap_blocks_reflection_context_fit import (
    looks_like_context_overflow as reflection_looks_like_context_overflow,
)
from spejder.workflows.bootstrap_blocks_scrub import (
    _scrub_self_introduction_draft,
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
# Voice Update (ADR-0003 / ADR-0006 S7): short preserve / minimal-edit only.
_VOICE_PRESERVE_INSTRUCTION = (
    "Preserve accurate prior wording; make minimal edits only to reflect new sources."
)
# Self-introduction Update (ADR-0007 S1): hardened structure + baseline person-claims.
_SELF_INTRODUCTION_PRESERVE_INSTRUCTION = (
    "Preserve accurate prior wording; make minimal edits only to reflect new sources. "
    "Prefer prior reviewed structure/sectioning. "
    "Keep baseline person-claims/facts when new sources do not require "
    "correction or removal of those person-claims."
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
    return [str(s).strip() for s in (profile.missing_skills_suggestions or []) if str(s).strip()]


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
        parts.append(_VOICE_PRESERVE_INSTRUCTION)
        parts.append(f"PRIOR COMMITTED VOICE:\n{prior or '(none)'}")
    parts.append("COVER LETTER SOURCES:\n" + "\n\n---\n\n".join(letters))
    return "\n\n".join(parts)


def _strip_letter_chrome_from_draft(draft: str) -> str:
    """Drop letter/assistant chrome from SI draft (widened multilingual scrub).

    Uses the always-on quality-mine chrome strip so English and multilingual
    assistant/instruction samples never reach draft, diff, accept, or Copy.
    Does not blanket-scrub employers from CV or approved prior Self-introduction.
    """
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
    # Letter strip-tokens only (Decision 5.3) — not a blanket CV/prior employer scrub.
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
        "Do not include assistant chrome or letter-to-employer tone "
        "(for example: 'Here is your updated text', 'Feel free to adjust', "
        "looking forward to hearing from you, well-suited for this role).",
        "Output ONLY the updated text (no preamble).",
    ]
    if preserve:
        parts.append(_SELF_INTRODUCTION_PRESERVE_INSTRUCTION)
        parts.append(f"PRIOR COMMITTED SELF-INTRODUCTION:\n{prior or '(none)'}")
    if cv_text.strip():
        parts.append(f"CV TEXT:\n{cv_text.strip()}")
    if have:
        parts.append("SKILLS I HAVE (all):\n" + "\n".join(f"- {s}" for s in have))
    if accents:
        parts.append("PROCESSED LETTER ACCENTS:\n" + "\n\n---\n\n".join(accents))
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


def _cleanup_reflection_notes(notes: str) -> str:
    """Whitespace / heading normalize — only cleanup before visible Reflection draft.

    ADR-0008 Decision 5 / S2: visible draft equals model analysis notes after this
    cleanup only (not canned report-substituted prose). Empty → caller hard-fails.
    Also drops known synthetic ``## general`` (and its section body) so it is not
    shown — ADR-0008 S1; does not invent a replacement bucket.
    """
    text = (notes or "").replace("\r\n", "\n").strip()
    if not text:
        return ""
    lines: list[str] = []
    skipping_general = False
    for line in text.splitlines():
        heading = re.match(r"^(#{1,6})\s+(.*)$", line.strip())
        if heading:
            body = heading.group(2).strip()
            if body.lower() == "general":
                skipping_general = True
                continue
            skipping_general = False
            lines.append(f"{heading.group(1)} {body}" if body else heading.group(1))
        elif skipping_general:
            continue
        else:
            lines.append(line.rstrip())
    cleaned = "\n".join(lines).strip()
    return cleaned + "\n" if cleaned else ""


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
        "Visible draft is your analysis notes after cleanup (not report-shaped "
        "prose); the technical report with counts stays hidden Update write-input.",
        "Do not invent a catch-all synthetic interest bucket for missing areas.",
    ]
    if mode == "update":
        parts.append(
            "Update mode: prior report plus delta since last successful accept "
            "(status re-entry allowed as low noise)."
        )
        parts.append(f"PRIOR TECHNICAL ANALYSIS REPORT:\n{report or '(none)'}")
    else:
        parts.append("Generate mode: full recount into a new report from the applicable corpus.")
        if report.strip():
            parts.append(f"REBUILT TECHNICAL ANALYSIS REPORT:\n{report}")
    if want:
        parts.append("WANT SKILLS:\n" + "\n".join(f"- {s}" for s in want))
    if feedback:
        parts.append("FEEDBACK:\n" + "\n".join(f"- {f}" for f in feedback))
    if applied:
        parts.append("APPLIED-POSITION ANALYSIS:\n" + "\n".join(f"- {a}" for a in applied))
    parts.append(
        "Output brief analysis notes only (full recount; do not edit prior visible Reflection in place)."
    )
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
    # Status-only: soft_note carries canonical sorry; draft is never the sorry string.
    # Generate → empty draft; Update → keep committed base (Decision 11).
    usable = [text for _, text in pairs if text.strip()]
    if not usable:
        draft = prior if mode == "update" else ""
        return {
            "draft": draft,
            "committed": prior,
            "diff_html": render_portrait_diff_html(prior, draft),
            "soft_note": SORRY,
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
        soft_note = "Letter accents were skipped after prep; continuing on CV and Have."
    cv_path = cv_file_path(profile)
    # ADR-0006 S8 Empty B: ImportError from missing PDF tooling on an existing
    # .pdf is a distinct failure-to-read (not silent empty). Omit CV; same Have
    # gate as Empty A. Absent/non-file .pdf never reaches extract → Empty A.
    pdf_tooling_missing = False
    try:
        cv_text = _cv_text(profile)
    except ImportError:
        if os.path.isfile(cv_path) and cv_path.lower().endswith(".pdf"):
            pdf_tooling_missing = True
            cv_text = ""
        else:
            raise
    have = _skills_have(profile)
    # ADR-0006 S8 Empty / Failure: empty, missing, or unusable CV of any kind
    # (PDF with no text layer, empty plain text, missing path, tooling gap, etc.).
    # Usable Have → omit CV and continue (soft note allowed for .pdf). No Have →
    # refuse; do not invent CV wording and do not run OCR.
    if not cv_text.strip():
        if not have:
            # ADR-0006 S8 Failure B: existing .pdf + missing tooling → refuse with
            # tooling cue (Failure A keeps the generic empty/unusable wording).
            if pdf_tooling_missing:
                raise SelfIntroductionPrepareError(
                    _self_introduction_hard_fail_message(
                        mode,
                        "PDF tooling is missing and there are no Have skills to continue with",
                    )
                )
            raise SelfIntroductionPrepareError(
                _self_introduction_hard_fail_message(
                    mode,
                    "CV has no usable extractable text and there are no Have "
                    "skills to continue with",
                )
            )
        if pdf_tooling_missing:
            soft_note = _join_soft_notes(
                soft_note,
                "CV was skipped (PDF tooling is missing); continuing on Have",
            )
        elif os.path.isfile(cv_path) and cv_path.lower().endswith(".pdf"):
            # Empty A PDF soft note: only when an existing .pdf was read and
            # returned empty (no usable text layer). Absent/non-file .pdf paths
            # share Empty A continue-on-Have but must not claim a text-layer skip.
            soft_note = _join_soft_notes(
                soft_note,
                "CV was skipped (no extractable text); continuing on Have",
            )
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
                drop_note = "Accents were dropped for context fit; continuing on CV and Have"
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
                _self_introduction_hard_fail_message(mode, str(exc) or type(exc).__name__)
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
    """Reflection: Want + feedback + applied → hidden report + notes-as-visible draft.

    ADR-0008: never invent a synthetic interest bucket. Visible draft is model
    analysis notes after documented cleanup (not canned report prose). All
    slices empty or invalid (no interest signals) → insufficient/skip (not
    accept-ready). Unusable model/system result with usable corpus remaining →
    hard-fail (committed / report / date unchanged). Empty notes after cleanup
    → hard-fail (S2).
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

    def _report_from_leftover(
        w: list[str],
        fb: list[str],
        ap: list[str],
    ) -> str:
        """Hidden report counts from the corpus leftover actually sent to the model."""
        if mode == "update":
            leftover_counts = _interest_counts_from_sources(
                w,
                fb,
                ap,
                base=_parse_report_counts(prior_report),
            )
        else:
            leftover_counts = _interest_counts_from_sources(w, fb, ap, base=None)
        return _format_reflection_report(leftover_counts)

    # Pre-fit report for fit measurement; rebuilt from leftover after fit / overflow drop.
    report = _report_from_leftover(want, feedback, applied)
    report_for_prompt = prior_report if mode == "update" else report

    def _reflection_full_prompt(
        w: list[str],
        fb: list[str],
        ap: list[str],
    ) -> str:
        built = _build_reflection_prompt(
            report=report_for_prompt,
            want=w,
            feedback=fb,
            applied=ap,
            mode=mode,
        )
        if mode == "update":
            built = built + "\n\nUPDATED TECHNICAL ANALYSIS REPORT:\n" + report
        return built

    set_progress_phase("reflection", PHASE_FITTING_CONTEXT)
    soft_note = ""
    want, feedback, applied, fit_note = fit_reflection_corpus(
        want=want,
        feedback=feedback,
        applied=applied,
        profile=profile,
        mode=mode,
        build_prompt=_reflection_full_prompt,
        prepare_error=ReflectionPrepareError,
    )
    if fit_note:
        soft_note = _join_soft_notes(soft_note, fit_note)
    # Stage / prompt report from fitted leftover (not pre-fit full corpus).
    report = _report_from_leftover(want, feedback, applied)
    report_for_prompt = prior_report if mode == "update" else report
    prompt = _reflection_full_prompt(want, feedback, applied)
    try:
        set_progress_phase("reflection", PHASE_CALLING_MODEL)
        notes = _run_llm(llm, prompt, profile)
    except Exception as exc:
        if reflection_looks_like_context_overflow(exc):
            # ADR-0008 S3 Success: lower-priority slices remain and Want alone
            # fits → drop applied then feedback, soft-note, retry once (mirror SI).
            # Decision 7 refuse only when leftover still will not fit.
            if applied or feedback:
                report = _report_from_leftover(want, [], [])
                report_for_prompt = prior_report if mode == "update" else report
                leftover_prompt = _reflection_full_prompt(want, [], [])
                leftover_fits = prompt_fits_context(leftover_prompt, profile)
            else:
                leftover_fits = False
            if (applied or feedback) and leftover_fits:
                drop_parts: list[str] = []
                if applied:
                    applied = []
                    drop_parts.append(
                        "Applied-position analysis was dropped for Reflection context fit"
                    )
                if feedback:
                    feedback = []
                    drop_parts.append(
                        "Feedback was dropped for Reflection context fit; continuing on Want"
                    )
                soft_note = _join_soft_notes(soft_note, ". ".join(drop_parts))
                prompt = leftover_prompt
                try:
                    set_progress_phase("reflection", PHASE_CALLING_MODEL)
                    notes = _run_llm(llm, prompt, profile)
                except Exception as retry_exc:
                    if reflection_looks_like_context_overflow(retry_exc):
                        raise ReflectionPrepareError(
                            reflection_context_fit_refuse_message(mode=mode)
                        ) from retry_exc
                    raise ReflectionPrepareError(
                        _reflection_hard_fail_message(
                            mode, str(retry_exc) or type(retry_exc).__name__
                        )
                    ) from retry_exc
            else:
                raise ReflectionPrepareError(
                    reflection_context_fit_refuse_message(mode=mode)
                ) from exc
        else:
            # ADR-0008: model/system fail → hard-fail cue; do not invent a bucket.
            raise ReflectionPrepareError(
                _reflection_hard_fail_message(mode, str(exc) or type(exc).__name__)
            ) from exc
    set_progress_phase("reflection", PHASE_SHAPING_OUTPUT)
    draft = _cleanup_reflection_notes(notes)
    if not draft.strip():
        raise ReflectionPrepareError(
            _reflection_hard_fail_message(
                mode,
                "the model returned empty or unusable analysis notes",
            )
        )
    set_pending_reflection_report(profile, report)
    result: dict[str, Any] = {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }
    if soft_note:
        result["soft_note"] = soft_note
    return result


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
