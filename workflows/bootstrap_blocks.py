"""ADR-0003 / ADR-0006 / ADR-0007 / ADR-0008 / ADR-0009: SI / Reflection / voice Update·Generate·Save·Discard·Copy."""

from __future__ import annotations

from typing import Any

from spejder.config import AppConfig
from spejder.db import update_job_cover_letter_text
from spejder.workflows.bootstrap_blocks_prepare import (
    SORRY,
    BootstrapBlockPrepareError,
    ReflectionInsufficientError,
    ReflectionPrepareError,
    SelfIntroductionPrepareError,
    configured_voice_languages,
    letter_language_for_voice,
    prepare,
)
from spejder.workflows.bootstrap_blocks_progress import (
    progress_status,
    record_progress_timing_sample,
)
from spejder.workflows.bootstrap_blocks_store import (
    DISCARD_CONFIRM,
    UPDATE_HINT,
    BlockBusyError,
    accept_block,
    chrome_state,
    clear_pending_reflection_report,
    discard_block,
    last_generated_day,
    load_block_text,
    load_reflection_report,
    reflection_report_path,
    save_block_text,
    save_reflection_report,
    set_last_generated_day,
    set_pending_reflection_report,
)

__all__ = [
    "SORRY",
    "DISCARD_CONFIRM",
    "UPDATE_HINT",
    "BlockBusyError",
    "BootstrapBlockPrepareError",
    "ReflectionInsufficientError",
    "ReflectionPrepareError",
    "SelfIntroductionPrepareError",
    "accept_block",
    "chrome_state",
    "clear_pending_reflection_report",
    "configured_voice_languages",
    "discard_block",
    "display_block_text",
    "last_generated_day",
    "letter_language_for_voice",
    "load_block_text",
    "load_reflection_report",
    "prepare_generate",
    "prepare_update",
    "progress_status",
    "record_progress_timing_sample",
    "reflection_report_path",
    "save_block_text",
    "save_cover_letter_text",
    "save_reflection_report",
    "set_last_generated_day",
    "set_pending_reflection_report",
]


def prepare_update(block_id: str, db_path: str, profile: AppConfig, llm: Any) -> dict[str, Any]:
    return prepare(block_id, db_path, profile, llm, mode="update")


def prepare_generate(block_id: str, db_path: str, profile: AppConfig, llm: Any) -> dict[str, Any]:
    return prepare(block_id, db_path, profile, llm, mode="generate")


def save_cover_letter_text(db_path: str, job_id: int, text: str) -> bool:
    """Edit+save cover letter and bump job last-mod (editable after first save)."""
    return update_job_cover_letter_text(db_path, job_id, text)


def display_block_text(block_id: str, profile: AppConfig) -> str:
    """File text for UI; never-attempted / empty committed stays empty (sorry is status-only after attempt)."""
    return load_block_text(block_id, profile)
