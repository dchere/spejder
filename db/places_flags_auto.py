"""Auto-promote / idle-clear for places.flags Promote bit."""

from __future__ import annotations

from .connection import _connect
from .places_flags import (
    PLACE_FLAG_PROMOTE,
    PLACE_FLAG_PROMOTE_TOUCHED,
    place_has_flag,
    with_flag,
)

__all__ = [
    "auto_promote_if_untouched",
    "auto_clear_promote_if_untouched_and_idle",
]


def _place_has_active_pipeline_jobs(cur, place_id: int) -> bool:
    """True when any membership job is applied=1 AND interview_stopped=0."""
    from .places import _alias_keys_for_place, place_alias_key

    keys = _alias_keys_for_place(cur, int(place_id))
    if not keys:
        return False
    cur.execute(
        """
        SELECT place FROM jobs
        WHERE applied=1 AND COALESCE(interview_stopped, 0)=0
          AND TRIM(COALESCE(place, '')) != ''
        """
    )
    for (place,) in cur.fetchall():
        if place_alias_key(str(place or "")) in keys:
            return True
    return False


def auto_promote_if_untouched(db_path: str, place_id: int) -> bool:
    """Set Promote when untouched. Returns True when flags changed."""
    from .places import _now, ensure_places_schema

    pid = int(place_id)
    if pid <= 0:
        return False
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT flags, display_name FROM places WHERE id=?", (pid,))
        row = cur.fetchone()
        if row is None:
            return False
        from .places import is_unknown_place

        if is_unknown_place(str(row[1] or "")):
            return False
        flags = int(row[0] or 0)
        if place_has_flag(flags, PLACE_FLAG_PROMOTE_TOUCHED):
            return False
        if place_has_flag(flags, PLACE_FLAG_PROMOTE):
            return False
        new_flags = with_flag(flags, PLACE_FLAG_PROMOTE, True)
        cur.execute(
            "UPDATE places SET flags=?, updated_at=? WHERE id=?",
            (new_flags, _now(), pid),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def auto_clear_promote_if_untouched_and_idle(db_path: str, place_id: int) -> bool:
    """Clear Promote when untouched and no remaining applied∧¬stopped jobs."""
    from .places import _now, ensure_places_schema

    pid = int(place_id)
    if pid <= 0:
        return False
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT flags FROM places WHERE id=?", (pid,))
        row = cur.fetchone()
        if row is None:
            return False
        flags = int(row[0] or 0)
        if place_has_flag(flags, PLACE_FLAG_PROMOTE_TOUCHED):
            return False
        if not place_has_flag(flags, PLACE_FLAG_PROMOTE):
            return False
        if _place_has_active_pipeline_jobs(cur, pid):
            return False
        new_flags = with_flag(flags, PLACE_FLAG_PROMOTE, False)
        cur.execute(
            "UPDATE places SET flags=?, updated_at=? WHERE id=?",
            (new_flags, _now(), pid),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()
