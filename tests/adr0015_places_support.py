"""Shared helpers for ADR-0015 Places catalog use-case tests.

Resolve Places APIs at call time so collection succeeds before Dev lands the
surface; missing APIs fail as AssertionError (red assertion), not import error.
"""

from __future__ import annotations

import importlib
import os
from typing import Any, Callable

from spejder.db import ensure_db, upsert_job
from spejder.db.connection import _connect


def require_attr(obj: Any, name: str, *, label: str) -> Any:
    if not hasattr(obj, name):
        raise AssertionError(f"ADR-0015 expected {label}.{name}")
    return getattr(obj, name)


def require_db(name: str) -> Any:
    import spejder.db as db_mod

    return require_attr(db_mod, name, label="spejder.db")


def require_module_attr(module_name: str, name: str) -> Any:
    try:
        mod = importlib.import_module(module_name)
    except ImportError as exc:
        raise AssertionError(f"ADR-0015 expected module {module_name}") from exc
    return require_attr(mod, name, label=module_name)


def read_template(name: str) -> str:
    templates_dir = os.path.join(
        os.path.dirname(os.path.dirname(__file__)),
        "templates",
    )
    path = os.path.join(templates_dir, name)
    if not os.path.isfile(path):
        raise AssertionError(f"ADR-0015 expected template {name} at {path}")
    with open(path, encoding="utf-8") as handle:
        return handle.read()


def insert_job(
    db_path: str,
    link: str,
    *,
    company: str | None = None,
    title: str | None = None,
    place: str = "",
    work_type: str = "",
) -> int:
    # Unique company/title per link so position-dedupe never collapses fixtures.
    company_value = company if company is not None else f"Co-{link}"
    title_value = title if title is not None else f"Role-{link}"
    upsert_job(
        db_path,
        {
            "source": "Test",
            "company": company_value,
            "title": title_value,
            "place": place,
            "work_type": work_type,
            "position_link": link,
            "raw_text": "raw",
        },
    )
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM jobs WHERE position_link=?", (link,))
        row = cur.fetchone()
        if row is None:
            raise AssertionError(
                f"ADR-0015 insert_job: no job row for position_link={link!r}"
            )
        return int(row[0])
    finally:
        conn.close()


def ensure_places(db_path: str) -> None:
    ensure = require_db("ensure_places_from_jobs")
    ensure(db_path)


def place_id(db_path: str, display_name: str) -> int:
    ensure_places(db_path)
    list_rows = require_db("list_place_catalog_rows")
    for row in list_rows(db_path):
        if row["display_name"] == display_name:
            return int(row["id"])
    raise AssertionError(f"ADR-0015 place not found: {display_name!r}")


def place_names(db_path: str) -> set[str]:
    ensure_places(db_path)
    list_rows = require_db("list_place_catalog_rows")
    return {str(row["display_name"]) for row in list_rows(db_path)}


def place_rows(db_path: str) -> list[dict]:
    ensure_places(db_path)
    list_rows = require_db("list_place_catalog_rows")
    return list(list_rows(db_path))


def job_viewed(db_path: str, job_id: int) -> int:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT COALESCE(viewed, 0) FROM jobs WHERE id=?", (job_id,))
        return int(cur.fetchone()[0])
    finally:
        conn.close()


def job_pipeline_state(db_path: str, job_id: int) -> dict:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT COALESCE(viewed, 0), COALESCE(hidden, 0),
                   COALESCE(applied, 0), COALESCE(on_interview, 0),
                   COALESCE(interview_stopped, 0), COALESCE(category, ''),
                   COALESCE(relevance_score, 0), COALESCE(relevance_reason, ''),
                   COALESCE(place, ''), COALESCE(work_type, '')
            FROM jobs WHERE id=?
            """,
            (job_id,),
        )
        row = cur.fetchone()
        return {
            "viewed": int(row[0]),
            "hidden": int(row[1]),
            "applied": int(row[2]),
            "on_interview": int(row[3]),
            "interview_stopped": int(row[4]),
            "category": str(row[5] or ""),
            "relevance_score": float(row[6] or 0),
            "relevance_reason": str(row[7] or ""),
            "place": str(row[8] or ""),
            "work_type": str(row[9] or ""),
        }
    finally:
        conn.close()


def place_flags(db_path: str, pid: int) -> int:
    get_flags = require_db("get_place_flags")
    return int(get_flags(db_path, pid))


def has_flag(flags: int, bit: int) -> bool:
    helper = require_db("place_has_flag")
    return bool(helper(flags, bit))


def flag(name: str) -> int:
    return int(require_db(name))


def set_promote(db_path: str, pid: int, promote: bool, *, touch: bool) -> Any:
    setter = require_db("set_place_promote")
    return setter(db_path, pid, promote, touch=touch)


def set_avoid(db_path: str, pid: int, avoid: bool, *, bulk: bool) -> Any:
    setter = require_db("set_place_avoid")
    return setter(db_path, pid, avoid, bulk=bulk)


def apply_place_stop_promote_choice(
    db_path: str, job_id: int, *, keep: bool
) -> Any:
    """Operator answer to the Stop keep-promoting ask for a place membership job.

    This is the Stop-keep / Stop-discard path (not a manual set_place_promote).
    """
    try:
        fn = require_module_attr(
            "spejder.workflows.place_catalog",
            "apply_place_stop_promote_choice",
        )
    except AssertionError:
        fn = require_db("apply_place_stop_promote_choice")
    return fn(db_path, job_id, keep=keep)


def apply_place_avoid_dialog(
    db_path: str, place_id: int, *, avoid: bool, choice: str
) -> Any:
    """Operator Yes / No / Cancel answer on the Places Avoid dialog.

    choice is 'yes', 'no', or 'cancel'. Cancel must leave flag and viewed unchanged.
    """
    try:
        fn = require_module_attr(
            "spejder.workflows.place_catalog",
            "apply_place_avoid_dialog",
        )
    except AssertionError:
        fn = require_db("apply_place_avoid_dialog")
    return fn(db_path, place_id, avoid=avoid, choice=choice)


def company_promote_bonus(profile: Any) -> float:
    return float(getattr(profile, "applied_company_bonus", 0.0) or 0.0)


def score_jobs(db_path: str, profile: Any) -> tuple[int, Any]:
    from spejder.jobs.scoring import apply_relevance

    return apply_relevance(db_path, profile)


def make_score_profile(*, bonus: float = 0.75) -> Any:
    from unittest.mock import MagicMock

    from spejder.config import AppConfig

    profile = MagicMock(spec=AppConfig)
    profile.include_keywords = []
    profile.exclude_keywords = []
    profile.learned_include_keywords = []
    profile.learned_exclude_keywords = []
    profile.min_score = 0.0
    profile.user_skills = []
    profile.unwanted_skills = []
    profile.blocked_skills = []
    profile.known_skill_patterns = []
    profile.skill_match_weight = 0.0
    profile.skill_missing_penalty = 0.0
    profile.skill_unwanted_penalty = 0.0
    profile.easy_apply_bonus = 0.0
    profile.applied_company_bonus = bonus
    return profile


def open_temp_db(tmpdir: str) -> str:
    db_path = os.path.join(tmpdir, "jobs.db")
    ensure_db(db_path)
    return db_path


def merge_places(db_path: str, ids: list[int], display_name: str) -> dict:
    try:
        merge = require_module_attr(
            "spejder.workflows.place_catalog", "merge_places"
        )
        return dict(merge(db_path, ids, display_name))
    except AssertionError:
        merge_rows = require_db("merge_place_rows")
        return dict(merge_rows(db_path, ids, display_name))


def rename_place(db_path: str, pid: int, display_name: str) -> dict:
    try:
        rename = require_module_attr(
            "spejder.workflows.place_catalog", "rename_place"
        )
        return dict(rename(db_path, pid, display_name))
    except AssertionError:
        rename_row = require_db("rename_place_row")
        return dict(rename_row(db_path, pid, display_name))


def delete_place(db_path: str, pid: int) -> dict:
    try:
        delete = require_module_attr(
            "spejder.workflows.place_catalog", "delete_place"
        )
        return dict(delete(db_path, pid))
    except AssertionError:
        delete_row = require_db("delete_place_row")
        return dict(delete_row(db_path, pid))


def delete_places(db_path: str, ids: list[int]) -> dict:
    try:
        delete = require_module_attr(
            "spejder.workflows.place_catalog", "delete_places"
        )
        return dict(delete(db_path, ids))
    except AssertionError:
        delete_rows = require_db("delete_place_rows")
        return dict(delete_rows(db_path, ids))


def run_empty_place_prune(
    db_path: str, *, on_stage: Callable[..., Any] | None = None
) -> list[int]:
    prune = require_module_attr(
        "spejder.workflows.place_catalog", "run_empty_place_prune"
    )
    if on_stage is None:
        return list(prune(db_path))
    return list(prune(db_path, on_stage=on_stage))


def resolve_place(db_path: str, raw: str) -> Any:
    return require_db("resolve_place")(db_path, raw)


def get_jobs_by_place(db_path: str, place: str, *, limit: int = 0) -> list[dict]:
    return list(require_db("get_jobs_by_place")(db_path, place, limit=limit))


def get_promoted_place_keys(db_path: str) -> set[str]:
    return set(require_db("get_promoted_place_keys")(db_path))


def render_places_table_html(rows: list[dict]) -> str:
    try:
        render = require_module_attr(
            "spejder.managers.dashboard_places_table",
            "_render_places_table_html",
        )
        return str(render(rows))
    except AssertionError:
        render = require_module_attr(
            "spejder.managers.dashboard_places_table",
            "render_places_table_html",
        )
        return str(render(rows))
