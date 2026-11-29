"""Update/Generate corpus assembly and LLM prepare for ADR-0003 bootstrap blocks."""

from __future__ import annotations

import re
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
from spejder.workflows.bootstrap_blocks_store import (
    BlockBusyError,
    last_generated_day,
    load_block_text,
    lock_for,
)
from spejder.workflows.user_portrait import (
    cv_file_path,
    render_portrait_diff_html,
)

SORRY = "Sorry — there isn’t enough data right now to say something specific."
_PRESERVE_INSTRUCTION = (
    "Preserve accurate prior wording; make minimal edits only to reflect new sources."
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


def _build_portrait_like_prompt(
    *,
    kind: str,
    prior: str,
    cv_text: str,
    have: list[str],
    want: list[str],
    feedback: list[str],
    preserve: bool,
) -> str:
    label = (
        "professional portrait (who-I-am)"
        if kind == "portrait"
        else "Reflection (interests/growth)"
    )
    parts = [
        f"You are writing an English {label}.",
        "Output ONLY the updated text (no preamble).",
    ]
    if preserve:
        parts.append(_PRESERVE_INSTRUCTION)
        parts.append(f"PRIOR COMMITTED TEXT:\n{prior or '(none)'}")
    if cv_text.strip():
        parts.append(f"CV TEXT:\n{cv_text.strip()}")
    if have:
        parts.append("SKILLS I HAVE (all):\n" + "\n".join(f"- {s}" for s in have))
    if want:
        parts.append("SKILLS TO LEARN / WANT (all):\n" + "\n".join(f"- {s}" for s in want))
    if feedback:
        parts.append("INTERVIEW FEEDBACK:\n" + "\n".join(f"- {f}" for f in feedback))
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
    draft = _run_llm(llm, prompt, profile)
    return {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }


def _prepare_portrait_like(
    block_id: str,
    db_path: str,
    profile: AppConfig,
    llm: Any,
    *,
    mode: str,
) -> dict[str, Any]:
    prior = load_block_text(block_id, profile)
    since = last_generated_day(block_id, profile) if mode == "update" else None
    prompt = _build_portrait_like_prompt(
        kind=block_id,
        prior=prior,
        cv_text=_cv_text(profile),
        have=_skills_have(profile),
        want=_skills_want(profile),
        feedback=_feedback_items(db_path, since),
        preserve=(mode == "update"),
    )
    draft = _run_llm(llm, prompt, profile)
    return {
        "draft": draft,
        "committed": prior,
        "diff_html": render_portrait_diff_html(prior, draft),
    }


def prepare(block_id: str, db_path: str, profile: AppConfig, llm: Any, mode: str) -> dict[str, Any]:
    lock = lock_for(block_id)
    if not lock.acquire(blocking=False):
        raise BlockBusyError(f"block {block_id} busy: update/generate already in progress")
    try:
        if block_id.startswith("voice:"):
            return _prepare_voice(block_id, db_path, profile, llm, mode=mode)
        if block_id in ("portrait", "reflection"):
            return _prepare_portrait_like(block_id, db_path, profile, llm, mode=mode)
        raise ValueError(f"unknown block_id: {block_id}")
    finally:
        lock.release()
