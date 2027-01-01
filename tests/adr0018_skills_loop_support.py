"""Helpers for ADR-0018 skills-loop place use-case tests.

Call the dashboard skills-loop surface. Missing empty-place handling fails as
AssertionError on stored place or rescore, not as an import error.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import patch

from spejder.config import AppConfig
from spejder.db import (
    get_jobs_for_active_rescore,
    replace_job_skills,
    set_job_applied,
    set_job_interview_stopped,
    set_job_on_interview,
)
from spejder.db.connection import _connect
from spejder.tests.adr0015_places_support import insert_job, job_pipeline_state
from spejder.workflows.dashboard import populate_missing_dashboard_skills

RESCORE_SENTINEL_SCORE = -999.0
RESCORE_SENTINEL_REASON = "ADR-0018-rescore-sentinel"
SCOPE_STATES = ("unviewed", "Applied", "Interview", "Stopped")


def leftover_blank_job(
    db_path: str,
    link: str,
    *,
    title: str,
    company: str = "Leftover Co",
    skills: list[str] | None = None,
) -> int:
    job_id = insert_job(
        db_path,
        link,
        place="",
        title=title,
        company=company,
    )
    replace_job_skills(db_path, job_id, skills if skills is not None else ["Python"])
    stamp_rescore_sentinel(db_path, job_id)
    return job_id


def unknown_place_job(
    db_path: str,
    link: str,
    *,
    title: str,
    company: str = "Unknown Co",
    skills: list[str] | None = None,
) -> int:
    job_id = insert_job(
        db_path,
        link,
        place="unknown",
        title=title,
        company=company,
    )
    replace_job_skills(db_path, job_id, skills if skills is not None else ["Python"])
    stamp_rescore_sentinel(db_path, job_id)
    return job_id


def put_job_in_skills_scope(db_path: str, job_id: int, scope: str) -> None:
    if scope == "unviewed":
        return
    if scope == "Applied":
        if not set_job_applied(db_path, job_id, True):
            raise AssertionError("ADR-0018 skills loop: could not mark job Applied")
        return
    if scope == "Interview":
        if not set_job_applied(db_path, job_id, True):
            raise AssertionError("ADR-0018 skills loop: could not mark job Applied")
        if not set_job_on_interview(db_path, job_id, True):
            raise AssertionError("ADR-0018 skills loop: could not mark job Interview")
        return
    if scope == "Stopped":
        if not set_job_applied(db_path, job_id, True):
            raise AssertionError("ADR-0018 skills loop: could not mark job Applied")
        if not set_job_interview_stopped(db_path, job_id, True):
            raise AssertionError("ADR-0018 skills loop: could not mark job Stopped")
        return
    raise AssertionError(f"ADR-0018 skills loop: unknown scope {scope!r}")


def stamp_rescore_sentinel(db_path: str, job_id: int) -> None:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            UPDATE jobs
            SET relevance_score=?, relevance_reason=?
            WHERE id=?
            """,
            (RESCORE_SENTINEL_SCORE, RESCORE_SENTINEL_REASON, int(job_id)),
        )
        conn.commit()
    finally:
        conn.close()


def job_was_rescored(db_path: str, job_id: int) -> bool:
    state = job_pipeline_state(db_path, job_id)
    score = float(state.get("relevance_score") or 0)
    reason = str(state.get("relevance_reason") or "")
    return score != RESCORE_SENTINEL_SCORE and reason != RESCORE_SENTINEL_REASON


def run_skills_loop(db_path: str, *, page_text: str) -> Any:
    """Skills loop as GUI sync runs it: active-rescore rows, skip cached skills."""
    runtime_profile = AppConfig()
    rows = get_jobs_for_active_rescore(db_path)
    with patch(
        "spejder.workflows.job_text_enrichment._get_position_page_context",
        return_value=page_text,
    ), patch(
        "spejder.parsers.web_parser._get_position_page_context",
        return_value=page_text,
    ):
        return populate_missing_dashboard_skills(
            db_path,
            runtime_profile,
            rows,
            llm=None,
        )
