"""Place catalog write helpers (merge / rename / delete / prune)."""

from __future__ import annotations

from typing import Optional

from .connection import _connect
from .places import (
    _alias_keys_for_place,
    _alias_owner,
    _insert_alias,
    _member_job_ids_for_keys,
    _now,
    ensure_places_schema,
    place_alias_key,
    rewrite_jobs_place_for_keys,
)


def _reject_foreign_display_alias(
    cur,
    display_name: str,
    allowed_ids: set[int],
    *,
    merge_hint: bool,
) -> None:
    """Raise ValueError when display_name's alias_key is owned outside allowed_ids."""
    owner = _alias_owner(cur, place_alias_key(display_name))
    if owner is not None and int(owner[0]) not in allowed_ids:
        owner_id, owner_name = owner
        label = (owner_name or "").strip() or f"id {owner_id}"
        if merge_hint:
            raise ValueError(
                f"display name {display_name!r} is already used by {label} "
                f"— merge that place too"
            )
        raise ValueError(
            f"display name {display_name!r} is already used by {label} "
            f"— merge that place instead"
        )


def merge_place_rows(
    db_path: str,
    place_ids: list[int],
    display_name: str,
) -> dict:
    """One transaction: survivor identity, alias re-point, job rewrite, delete losers."""
    ids = []
    seen: set[int] = set()
    for raw_id in place_ids:
        pid = int(raw_id)
        if pid <= 0 or pid in seen:
            continue
        seen.add(pid)
        ids.append(pid)
    name = (display_name or "").strip()
    if len(ids) < 2:
        raise ValueError("merge requires at least two distinct place_ids")
    if not name:
        raise ValueError("display_name is required")

    survivor_id = ids[0]
    loser_ids = ids[1:]
    now = _now()
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT id FROM places WHERE id=?", (survivor_id,))
        if cur.fetchone() is None:
            raise ValueError(f"place_id not found: {survivor_id}")
        for loser_id in loser_ids:
            cur.execute("SELECT id FROM places WHERE id=?", (loser_id,))
            if cur.fetchone() is None:
                raise ValueError(f"place_id not found: {loser_id}")

        _reject_foreign_display_alias(cur, name, set(ids), merge_hint=True)

        from .places_flags import merge_promote_flags

        placeholders = ",".join("?" * len(ids))
        cur.execute(
            f"SELECT id, COALESCE(flags, 0) FROM places WHERE id IN ({placeholders})",
            ids,
        )
        flags_by_id = {int(row[0]): int(row[1] or 0) for row in cur.fetchall()}
        merged_flags = merge_promote_flags(
            [flags_by_id.get(pid, 0) for pid in ids]
        )

        cur.execute(
            "UPDATE places SET display_name=?, flags=?, updated_at=? WHERE id=?",
            (name, merged_flags, now, survivor_id),
        )

        for loser_id in loser_ids:
            cur.execute(
                "UPDATE place_aliases SET place_id=? WHERE place_id=?",
                (survivor_id, loser_id),
            )
            cur.execute("DELETE FROM places WHERE id=?", (loser_id,))

        _insert_alias(cur, survivor_id, name, place_alias_key(name), now)

        keys_after = _alias_keys_for_place(cur, survivor_id)
        jobs_rewritten = rewrite_jobs_place_for_keys(cur, keys_after, name, now)
        conn.commit()
        return {
            "survivor_id": survivor_id,
            "deleted_ids": loser_ids,
            "display_name": name,
            "jobs_rewritten": jobs_rewritten,
            "flags": merged_flags,
        }
    finally:
        conn.close()


def rename_place_row(db_path: str, place_id: int, display_name: str) -> dict:
    name = (display_name or "").strip()
    if not name:
        raise ValueError("display_name is required")
    pid = int(place_id)
    now = _now()
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT id FROM places WHERE id=?", (pid,))
        if cur.fetchone() is None:
            raise ValueError(f"place_id not found: {pid}")
        _reject_foreign_display_alias(cur, name, {pid}, merge_hint=False)
        cur.execute(
            "UPDATE places SET display_name=?, updated_at=? WHERE id=?",
            (name, now, pid),
        )
        _insert_alias(cur, pid, name, place_alias_key(name), now)
        keys_after = _alias_keys_for_place(cur, pid)
        jobs_rewritten = rewrite_jobs_place_for_keys(cur, keys_after, name, now)
        conn.commit()
        return {
            "place_id": pid,
            "display_name": name,
            "jobs_rewritten": jobs_rewritten,
        }
    finally:
        conn.close()


def _cascade_delete_place_cur(cur, place_id: int) -> Optional[int]:
    """Delete one place + aliases + membership jobs on ``cur``.

    Returns jobs deleted, or ``None`` when the place row is already missing.
    """
    pid = int(place_id)
    cur.execute("SELECT id FROM places WHERE id=?", (pid,))
    if cur.fetchone() is None:
        return None
    keys = _alias_keys_for_place(cur, pid)
    job_ids = _member_job_ids_for_keys(cur, keys)
    if job_ids:
        placeholders = ",".join("?" * len(job_ids))
        cur.execute(
            f"DELETE FROM job_skills WHERE job_id IN ({placeholders})",
            job_ids,
        )
        cur.execute(f"DELETE FROM jobs WHERE id IN ({placeholders})", job_ids)
    cur.execute("DELETE FROM place_aliases WHERE place_id=?", (pid,))
    cur.execute("DELETE FROM places WHERE id=?", (pid,))
    return len(job_ids)


def delete_place_rows(db_path: str, place_ids: list[int]) -> dict:
    """Delete many places in one transaction. Missing ids are soft (already_gone)."""
    ids: list[int] = []
    seen: set[int] = set()
    for raw_id in place_ids or []:
        pid = int(raw_id)
        if pid <= 0 or pid in seen:
            continue
        seen.add(pid)
        ids.append(pid)

    deleted_ids: list[int] = []
    already_gone_ids: list[int] = []
    jobs_deleted = 0
    if not ids:
        return {
            "place_ids": [],
            "deleted_ids": [],
            "already_gone_ids": [],
            "jobs_deleted": 0,
            "count": 0,
        }

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        for pid in ids:
            jobs = _cascade_delete_place_cur(cur, pid)
            if jobs is None:
                already_gone_ids.append(pid)
            else:
                deleted_ids.append(pid)
                jobs_deleted += jobs
        conn.commit()
        return {
            "place_ids": ids,
            "deleted_ids": deleted_ids,
            "already_gone_ids": already_gone_ids,
            "jobs_deleted": jobs_deleted,
            "count": len(deleted_ids),
        }
    finally:
        conn.close()


def delete_place_row(db_path: str, place_id: int) -> dict:
    """Delete place+aliases and membership jobs. Idempotent if already gone."""
    pid = int(place_id)
    result = delete_place_rows(db_path, [pid])
    if pid in result["deleted_ids"]:
        return {
            "place_id": pid,
            "already_gone": False,
            "jobs_deleted": result["jobs_deleted"],
        }
    return {
        "place_id": pid,
        "already_gone": True,
        "jobs_deleted": 0,
    }


def prune_empty_places(
    db_path: str, place_ids: Optional[list[int]] = None
) -> list[int]:
    """Delete catalog places with zero membership jobs (optional id filter)."""
    conn = _connect(db_path)
    deleted: list[int] = []
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        if place_ids is None:
            cur.execute("SELECT id FROM places")
            targets = [int(row[0]) for row in cur.fetchall()]
        else:
            targets = [int(pid) for pid in place_ids]
        for pid in targets:
            keys = _alias_keys_for_place(cur, pid)
            if _member_job_ids_for_keys(cur, keys):
                continue
            cur.execute("DELETE FROM place_aliases WHERE place_id=?", (pid,))
            cur.execute("DELETE FROM places WHERE id=?", (pid,))
            deleted.append(pid)
        conn.commit()
        return deleted
    finally:
        conn.close()
