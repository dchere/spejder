"""Place promote / avoid flag helpers (bitfield on places.flags)."""

from __future__ import annotations

from typing import Optional

from .connection import _connect

PLACE_FLAG_PROMOTE = 1
PLACE_FLAG_PROMOTE_TOUCHED = 2
PLACE_FLAG_AVOID = 4


def place_has_flag(flags: int, bit: int) -> bool:
    return bool(int(flags or 0) & int(bit))


def with_flag(flags: int, bit: int, enabled: bool) -> int:
    value = int(flags or 0)
    bit = int(bit)
    if enabled:
        return value | bit
    return value & ~bit


def merge_promote_flags(participant_flags: list[int]) -> int:
    """Merge per ADR-0015 / Companies: Promote prefers Touched; Avoid=OR of all."""
    if not participant_flags:
        return 0
    values = [int(f or 0) for f in participant_flags]
    promote_bits = [place_has_flag(f, PLACE_FLAG_PROMOTE) for f in values]
    touched_bits = [
        place_has_flag(f, PLACE_FLAG_PROMOTE_TOUCHED) for f in values
    ]
    avoid = any(place_has_flag(f, PLACE_FLAG_AVOID) for f in values)
    any_touched = any(touched_bits)
    if any_touched:
        promote = any(
            promote for promote, touched in zip(promote_bits, touched_bits) if touched
        )
        touched = True
    else:
        promote = any(promote_bits)
        disagreed = any(promote_bits) and not all(promote_bits)
        touched = disagreed
    flags = 0
    if promote:
        flags = with_flag(flags, PLACE_FLAG_PROMOTE, True)
    if touched:
        flags = with_flag(flags, PLACE_FLAG_PROMOTE_TOUCHED, True)
    if avoid:
        flags = with_flag(flags, PLACE_FLAG_AVOID, True)
    return flags


def ensure_place_for_raw(db_path: str, raw: str) -> Optional[int]:
    """Create catalog row for non-blank raw if missing. Blank → None."""
    from .places import _insert_alias, _now, ensure_places_schema, place_alias_key

    text = (raw or "").strip()
    if not text:
        return None
    key = place_alias_key(text)
    if not key:
        return None
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            "SELECT place_id FROM place_aliases WHERE alias_key=? LIMIT 1",
            (key,),
        )
        row = cur.fetchone()
        if row:
            return int(row[0])
        now = _now()
        cur.execute(
            """
            INSERT INTO places (display_name, flags, created_at, updated_at)
            VALUES (?, 0, ?, ?)
            """,
            (text, now, now),
        )
        place_id = int(cur.lastrowid)
        _insert_alias(cur, place_id, text, key, now)
        conn.commit()
        return place_id
    finally:
        conn.close()


def get_place_flags(db_path: str, place_id: int) -> Optional[int]:
    from .places import ensure_places_schema

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT flags FROM places WHERE id=?", (int(place_id),))
        row = cur.fetchone()
        if row is None:
            return None
        return int(row[0] or 0)
    finally:
        conn.close()


def get_promoted_place_keys(db_path: str) -> set[str]:
    """Alias keys for every catalog place with the Promote bit set."""
    from .places import ensure_places_schema

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            """
            SELECT pa.alias_key, p.display_name
            FROM place_aliases pa
            JOIN places p ON p.id = pa.place_id
            WHERE (COALESCE(p.flags, 0) & ?) != 0
            """,
            (PLACE_FLAG_PROMOTE,),
        )
        from .places import is_unknown_place

        return {
            str(alias_key)
            for alias_key, display_name in cur.fetchall()
            if str(alias_key or "").strip()
            and not is_unknown_place(str(display_name or ""))
        }
    finally:
        conn.close()


def set_place_promote(
    db_path: str,
    place_id: int,
    promote: bool,
    *,
    touch: bool = True,
) -> dict:
    """Set/clear Promote; optionally set touched. Raises ValueError if missing."""
    from .places import _now, ensure_places_schema

    pid = int(place_id)
    if pid <= 0:
        raise ValueError("place_id is required")
    from .places import is_unknown_place

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT flags, display_name FROM places WHERE id=?", (pid,))
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"place_id not found: {pid}")
        flags = int(row[0] or 0)
        if is_unknown_place(str(row[1] or "")):
            return {
                "place_id": pid,
                "promote": False,
                "touched": place_has_flag(flags, PLACE_FLAG_PROMOTE_TOUCHED),
                "changed": False,
            }
        new_flags = with_flag(flags, PLACE_FLAG_PROMOTE, bool(promote))
        if touch:
            new_flags = with_flag(new_flags, PLACE_FLAG_PROMOTE_TOUCHED, True)
        if new_flags == flags:
            return {
                "place_id": pid,
                "promote": place_has_flag(new_flags, PLACE_FLAG_PROMOTE),
                "touched": place_has_flag(new_flags, PLACE_FLAG_PROMOTE_TOUCHED),
                "changed": False,
            }
        cur.execute(
            "UPDATE places SET flags=?, updated_at=? WHERE id=?",
            (new_flags, _now(), pid),
        )
        conn.commit()
        return {
            "place_id": pid,
            "promote": place_has_flag(new_flags, PLACE_FLAG_PROMOTE),
            "touched": place_has_flag(new_flags, PLACE_FLAG_PROMOTE_TOUCHED),
            "changed": True,
        }
    finally:
        conn.close()


def set_place_avoid(
    db_path: str,
    place_id: int,
    avoid: bool,
    *,
    bulk: bool,
) -> dict:
    """Set/clear Avoid; optional same-txn bulk viewed mutations. Raises ValueError if missing.

    bulk=False: flag only.
    bulk=True + On: viewed=1 for membership jobs with viewed=0 (clears soft-hide).
    bulk=True + Off: viewed=0 for membership jobs that are viewed and not applied /
    on_interview / interview_stopped. Never calls set_job_viewed(False).
    Never mutates Promote / Touched bits.
    """
    from .places import (
        _alias_keys_for_place,
        _member_job_ids_for_keys,
        _now,
        ensure_places_schema,
    )

    pid = int(place_id)
    if pid <= 0:
        raise ValueError("place_id is required")
    from .places import is_unknown_place

    avoid_on = bool(avoid)
    do_bulk = bool(bulk)
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT flags, display_name FROM places WHERE id=?", (pid,))
        row = cur.fetchone()
        if row is None:
            raise ValueError(f"place_id not found: {pid}")
        flags = int(row[0] or 0)
        if is_unknown_place(str(row[1] or "")):
            return {
                "place_id": pid,
                "avoid": False,
                "bulk": do_bulk,
                "jobs_updated": 0,
                "changed": False,
            }
        new_flags = with_flag(flags, PLACE_FLAG_AVOID, avoid_on)
        flag_changed = new_flags != flags
        jobs_updated = 0
        now = _now()

        if flag_changed:
            cur.execute(
                "UPDATE places SET flags=?, updated_at=? WHERE id=?",
                (new_flags, now, pid),
            )

        if do_bulk:
            keys = _alias_keys_for_place(cur, pid)
            job_ids = _member_job_ids_for_keys(cur, keys)
            if job_ids:
                placeholders = ",".join("?" * len(job_ids))
                if avoid_on:
                    cur.execute(
                        f"""
                        UPDATE jobs
                        SET viewed=1, hidden=0, updated_at=?
                        WHERE id IN ({placeholders})
                          AND COALESCE(viewed, 0)=0
                        """,
                        [now, *job_ids],
                    )
                else:
                    cur.execute(
                        f"""
                        UPDATE jobs
                        SET viewed=0, updated_at=?
                        WHERE id IN ({placeholders})
                          AND COALESCE(viewed, 0)=1
                          AND COALESCE(applied, 0)!=1
                          AND COALESCE(on_interview, 0)!=1
                          AND COALESCE(interview_stopped, 0)!=1
                        """,
                        [now, *job_ids],
                    )
                jobs_updated = int(cur.rowcount or 0)

        changed = flag_changed or jobs_updated > 0
        if changed:
            conn.commit()
        return {
            "place_id": pid,
            "avoid": place_has_flag(new_flags, PLACE_FLAG_AVOID),
            "bulk": do_bulk,
            "jobs_updated": jobs_updated,
            "changed": changed,
        }
    finally:
        conn.close()


def promote_status_for_place_job(db_path: str, job_id: int) -> dict:
    """Promote status for the job's place (catalogued)."""
    from .places import ensure_places_schema, resolve_place_cur

    jid = int(job_id)
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT place FROM jobs WHERE id=?", (jid,))
        row = cur.fetchone()
        if row is None:
            return {
                "job_id": jid,
                "place_id": None,
                "promote": False,
                "touched": False,
            }
        raw = str(row[0] or "")
        ref = resolve_place_cur(cur, raw)
        if ref.id is None:
            return {
                "job_id": jid,
                "place_id": None,
                "promote": False,
                "touched": False,
            }
        cur.execute("SELECT flags FROM places WHERE id=?", (int(ref.id),))
        flags_row = cur.fetchone()
        flags = int(flags_row[0] or 0) if flags_row else 0
        return {
            "job_id": jid,
            "place_id": int(ref.id),
            "promote": place_has_flag(flags, PLACE_FLAG_PROMOTE),
            "touched": place_has_flag(flags, PLACE_FLAG_PROMOTE_TOUCHED),
        }
    finally:
        conn.close()


__all__ = [
    "PLACE_FLAG_PROMOTE",
    "PLACE_FLAG_PROMOTE_TOUCHED",
    "PLACE_FLAG_AVOID",
    "place_has_flag",
    "with_flag",
    "merge_promote_flags",
    "ensure_place_for_raw",
    "get_place_flags",
    "get_promoted_place_keys",
    "set_place_promote",
    "set_place_avoid",
    "promote_status_for_place_job",
]
