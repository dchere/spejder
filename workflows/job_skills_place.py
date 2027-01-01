"""Skills-loop place trigger: empty place is not a cache skip (ADR-0018)."""

from __future__ import annotations


def stored_place_is_empty(row: dict) -> bool:
    """True when the row carries a blank stored place (leftover blank or new empty).

    Rows that omit ``place`` keep the previous cache-skip path so callers that
    pass id-only dicts still skip when skills are cached.
    """
    if "place" not in row:
        return False
    return not str(row.get("place") or "").strip()


def skip_cached_skills_loop_row(row: dict, skills: list, skip_cached: bool) -> bool:
    """Skip cached skills unless stored place is empty."""
    if not skip_cached or not skills:
        return False
    return not stored_place_is_empty(row)
