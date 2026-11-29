"""ADR-0003: Portrait / Reflection / per-language voice Update·Generate·Save·Copy."""

from __future__ import annotations

from typing import Any

from spejder.config import AppConfig
from spejder.db import update_job_cover_letter_text
from spejder.workflows.bootstrap_blocks_prepare import (
    SORRY,
    configured_voice_languages,
    letter_language_for_voice,
    prepare,
)
from spejder.workflows.bootstrap_blocks_store import (
    UPDATE_HINT,
    BlockBusyError,
    accept_block,
    chrome_state,
    last_generated_day,
    load_block_text,
    save_block_text,
    set_last_generated_day,
)

__all__ = [
    "SORRY",
    "UPDATE_HINT",
    "BlockBusyError",
    "accept_block",
    "chrome_state",
    "configured_voice_languages",
    "display_block_text",
    "last_generated_day",
    "letter_language_for_voice",
    "load_block_text",
    "prepare_generate",
    "prepare_update",
    "save_block_text",
    "save_cover_letter_text",
    "set_last_generated_day",
]


def prepare_update(block_id: str, db_path: str, profile: AppConfig, llm: Any) -> dict[str, Any]:
    return prepare(block_id, db_path, profile, llm, mode="update")


def prepare_generate(block_id: str, db_path: str, profile: AppConfig, llm: Any) -> dict[str, Any]:
    return prepare(block_id, db_path, profile, llm, mode="generate")


def save_cover_letter_text(db_path: str, job_id: int, text: str) -> bool:
    """Edit+save cover letter and bump job last-mod (editable after first save)."""
    return update_job_cover_letter_text(db_path, job_id, text)


def display_block_text(block_id: str, profile: AppConfig) -> str:
    """File text for UI; empty voice blocks show the canonical insufficient placeholder."""
    text = load_block_text(block_id, profile)
    if block_id.startswith("voice:") and not text.strip():
        return SORRY
    return text
