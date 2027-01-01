"""Place catalog: soft identity via aliases (no jobs.place_id FK)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

from .connection import _connect
from .deduplication_utils import _fold_danish_chars, _normalize_title_key


UNKNOWN_PLACE_DISPLAY = "unknown"


def place_alias_key(raw: str) -> str:
    """alias_key for place strings: fold Danish, then alphanumeric-only lower."""
    return _normalize_title_key(_fold_danish_chars(raw or ""))


def is_unknown_place(raw: str) -> bool:
    """True for the catalog leak row `unknown`, not leftover blank."""
    return (raw or "").strip().lower() == UNKNOWN_PLACE_DISPLAY


@dataclass(frozen=True)
class PlaceRef:
    """Resolved place identity. id is None when not in the catalog (ephemeral)."""

    id: Optional[int]
    display_name: str
    keys: frozenset[str]

    @property
    def catalogued(self) -> bool:
        return self.id is not None

    @property
    def dedupe_key(self) -> str:
        display_key = place_alias_key(self.display_name)
        if display_key:
            return display_key
        if self.keys:
            return next(iter(sorted(self.keys)))
        return ""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def ensure_places_schema(cur) -> None:
    """CREATE TABLE IF NOT EXISTS for places + place_aliases (bootstrap outside schema.py)."""
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS places (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            display_name TEXT NOT NULL,
            flags INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS place_aliases (
            place_id INTEGER NOT NULL,
            alias_raw TEXT NOT NULL,
            alias_key TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL,
            FOREIGN KEY (place_id) REFERENCES places(id) ON DELETE CASCADE
        )
        """
    )


def _ephemeral_ref(raw: str) -> PlaceRef:
    text = (raw or "").strip()
    key = place_alias_key(text)
    keys = frozenset({key}) if key else frozenset()
    return PlaceRef(id=None, display_name=text, keys=keys)


def resolve_place_cur(cur, raw: str) -> PlaceRef:
    ensure_places_schema(cur)
    text = (raw or "").strip()
    if not text:
        return PlaceRef(id=None, display_name="", keys=frozenset())
    key = place_alias_key(text)
    if not key:
        return _ephemeral_ref(text)
    cur.execute(
        """
        SELECT p.id, p.display_name
        FROM place_aliases pa
        JOIN places p ON p.id = pa.place_id
        WHERE pa.alias_key = ?
        LIMIT 1
        """,
        (key,),
    )
    row = cur.fetchone()
    if not row:
        return _ephemeral_ref(text)
    place_id = int(row[0])
    display_name = str(row[1] or "")
    cur.execute(
        "SELECT alias_key FROM place_aliases WHERE place_id=?",
        (place_id,),
    )
    keys = frozenset(
        str(alias_key)
        for (alias_key,) in cur.fetchall()
        if str(alias_key or "").strip()
    )
    return PlaceRef(id=place_id, display_name=display_name, keys=keys)


def resolve_place(db_path: str, raw: str) -> PlaceRef:
    conn = _connect(db_path)
    try:
        return resolve_place_cur(conn.cursor(), raw)
    finally:
        conn.close()


def place_for_operator_edit(db_path: str, raw: str) -> str:
    """Catalog select or type-in: agreed display name when catalogued, else typed."""
    text = (raw or "").strip()
    if not text:
        return ""
    ref = resolve_place(db_path, text)
    if ref.catalogued and str(ref.display_name or "").strip():
        return str(ref.display_name).strip()
    return text


def _insert_alias(cur, place_id: int, alias_raw: str, alias_key: str, now: str) -> bool:
    """Insert alias if alias_key is free. Returns True when inserted."""
    if not alias_key:
        return False
    cur.execute(
        "SELECT 1 FROM place_aliases WHERE alias_key=? LIMIT 1",
        (alias_key,),
    )
    if cur.fetchone():
        return False
    cur.execute(
        """
        INSERT INTO place_aliases (place_id, alias_raw, alias_key, created_at)
        VALUES (?, ?, ?, ?)
        """,
        (place_id, alias_raw, alias_key, now),
    )
    return True


def _alias_owner(cur, alias_key: str) -> Optional[tuple[int, str]]:
    """Return (place_id, display_name) when alias_key is owned, else None."""
    if not alias_key:
        return None
    cur.execute(
        """
        SELECT p.id, p.display_name
        FROM place_aliases pa
        JOIN places p ON p.id = pa.place_id
        WHERE pa.alias_key = ?
        LIMIT 1
        """,
        (alias_key,),
    )
    row = cur.fetchone()
    if not row:
        return None
    return int(row[0]), str(row[1] or "")


def ensure_places_from_jobs(db_path: str) -> int:
    """Idempotent bootstrap: catalog DISTINCT non-blank jobs.place. Returns rows created."""
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            """
            SELECT DISTINCT place FROM jobs
            WHERE TRIM(COALESCE(place, '')) != ''
            """
        )
        raws = [str(row[0] or "").strip() for row in cur.fetchall()]
        created = 0
        now = _now()
        for raw in raws:
            if not raw:
                continue
            key = place_alias_key(raw)
            if not key:
                continue
            cur.execute(
                "SELECT place_id FROM place_aliases WHERE alias_key=? LIMIT 1",
                (key,),
            )
            if cur.fetchone():
                continue
            cur.execute(
                """
                INSERT INTO places (display_name, created_at, updated_at)
                VALUES (?, ?, ?)
                """,
                (raw, now, now),
            )
            place_id = int(cur.lastrowid)
            _insert_alias(cur, place_id, raw, key, now)
            created += 1
        conn.commit()
        return created
    finally:
        conn.close()


def list_place_alias_search_rows(db_path: str, *, bootstrap: bool = True) -> list[dict]:
    """Alias strings plus display/flags for whole-alias fallback search.

    ``bootstrap=False`` reads existing catalog rows only (safe for GET).
    """
    if bootstrap:
        ensure_places_from_jobs(db_path)
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            """
            SELECT p.id, p.display_name, COALESCE(p.flags, 0), pa.alias_raw
            FROM place_aliases pa
            JOIN places p ON p.id = pa.place_id
            """
        )
        rows: list[dict] = []
        for place_id, display_name, flags, alias_raw in cur.fetchall():
            alias = str(alias_raw or "").strip()
            if not alias:
                continue
            rows.append(
                {
                    "place_id": int(place_id),
                    "display_name": str(display_name or ""),
                    "flags": int(flags or 0),
                    "alias_raw": alias,
                }
            )
        return rows
    finally:
        conn.close()


def get_place_alias_raws(db_path: str, place_id: int) -> list[str]:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            "SELECT alias_raw FROM place_aliases WHERE place_id=? ORDER BY alias_raw COLLATE NOCASE",
            (place_id,),
        )
        return [str(row[0] or "") for row in cur.fetchall()]
    finally:
        conn.close()


def get_place_job_ids(db_path: str, place_id: int) -> list[int]:
    """Job ids whose place key matches any alias of place_id."""
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            "SELECT alias_key FROM place_aliases WHERE place_id=?",
            (place_id,),
        )
        keys = {str(row[0] or "") for row in cur.fetchall() if str(row[0] or "").strip()}
        if not keys:
            return []
        cur.execute(
            "SELECT id, place FROM jobs WHERE TRIM(COALESCE(place, '')) != ''"
        )
        return [
            int(job_id)
            for job_id, place in cur.fetchall()
            if place_alias_key(str(place or "")) in keys
        ]
    finally:
        conn.close()


def count_place_jobs(db_path: str, place_id: int) -> int:
    return len(get_place_job_ids(db_path, place_id))


def place_exists(db_path: str, place_id: int) -> bool:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute("SELECT 1 FROM places WHERE id=? LIMIT 1", (place_id,))
        return cur.fetchone() is not None
    finally:
        conn.close()


def _member_job_ids_for_keys(cur, keys: set[str]) -> list[int]:
    if not keys:
        return []
    cur.execute(
        "SELECT id, place FROM jobs WHERE TRIM(COALESCE(place, '')) != ''"
    )
    return [
        int(job_id)
        for job_id, place in cur.fetchall()
        if place_alias_key(str(place or "")) in keys
    ]


def _alias_keys_for_place(cur, place_id: int) -> set[str]:
    cur.execute(
        "SELECT alias_key FROM place_aliases WHERE place_id=?",
        (place_id,),
    )
    return {str(row[0] or "") for row in cur.fetchall() if str(row[0] or "").strip()}


def rewrite_jobs_place_for_keys(cur, keys: set[str], display_name: str, now: str) -> int:
    job_ids = _member_job_ids_for_keys(cur, keys)
    if not job_ids:
        return 0
    placeholders = ",".join("?" * len(job_ids))
    cur.execute(
        f"UPDATE jobs SET place=?, updated_at=? WHERE id IN ({placeholders})",
        [display_name, now, *job_ids],
    )
    return len(job_ids)


def _stage_bucket(
    applied: int, on_interview: int, interview_stopped: int, category: str
) -> str | None:
    """Exclusive stage for Places tab counts: Stopped → Interview → Applied → category."""
    if applied == 1:
        if interview_stopped == 1:
            return "stopped"
        if on_interview == 1:
            return "interview"
        return "applied"
    cat = (category or "").strip().lower()
    if cat == "relevant":
        return "relevant"
    if cat == "not relevant":
        return "not_relevant"
    return None


def list_place_catalog_rows(db_path: str) -> list[dict]:
    """Places tab rows: bootstrap, then created_at / stage counts / not_viewed / alias_count."""
    from .places_flags import PLACE_FLAG_AVOID, PLACE_FLAG_PROMOTE, place_has_flag

    ensure_places_from_jobs(db_path)
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        ensure_places_schema(cur)
        cur.execute(
            "SELECT id, display_name, created_at, COALESCE(flags, 0) FROM places "
            "ORDER BY display_name COLLATE NOCASE ASC"
        )
        places = [
            (int(row[0]), str(row[1] or ""), str(row[2] or ""), int(row[3] or 0))
            for row in cur.fetchall()
        ]
        if not places:
            return []

        cur.execute("SELECT place_id, alias_key, alias_raw FROM place_aliases")
        aliases_by_id: dict[int, list[tuple[str, str]]] = {}
        key_to_ids: dict[str, set[int]] = {}
        for place_id, alias_key, alias_raw in cur.fetchall():
            pid = int(place_id)
            key = str(alias_key or "")
            aliases_by_id.setdefault(pid, []).append((key, str(alias_raw or "")))
            if key:
                key_to_ids.setdefault(key, set()).add(pid)

        zero = {
            "job_count": 0,
            "not_viewed_count": 0,
            "relevant_count": 0,
            "not_relevant_count": 0,
            "applied_count": 0,
            "interview_count": 0,
            "stopped_count": 0,
        }
        counts: dict[int, dict[str, int]] = {
            pid: dict(zero) for pid, _, _, _ in places
        }
        cur.execute(
            "SELECT place, COALESCE(applied, 0), COALESCE(on_interview, 0), "
            "COALESCE(interview_stopped, 0), COALESCE(category, ''), "
            "COALESCE(viewed, 0) "
            "FROM jobs WHERE TRIM(COALESCE(place, '')) != ''"
        )
        for (
            place,
            applied,
            on_interview,
            interview_stopped,
            category,
            viewed,
        ) in cur.fetchall():
            key = place_alias_key(str(place or ""))
            if not key:
                continue
            member_ids = key_to_ids.get(key)
            if not member_ids:
                continue
            bucket = _stage_bucket(
                int(applied or 0),
                int(on_interview or 0),
                int(interview_stopped or 0),
                str(category or ""),
            )
            unviewed = int(viewed or 0) == 0
            for pid in member_ids:
                row_counts = counts[pid]
                row_counts["job_count"] += 1
                if unviewed:
                    row_counts["not_viewed_count"] += 1
                if bucket == "relevant":
                    row_counts["relevant_count"] += 1
                elif bucket == "not_relevant":
                    row_counts["not_relevant_count"] += 1
                elif bucket == "applied":
                    row_counts["applied_count"] += 1
                elif bucket == "interview":
                    row_counts["interview_count"] += 1
                elif bucket == "stopped":
                    row_counts["stopped_count"] += 1

        rows: list[dict] = []
        for pid, display_name, created_at, flags in places:
            alias_list = aliases_by_id.get(pid, [])
            row_counts = counts.get(pid, zero)
            rows.append(
                {
                    "id": pid,
                    "display_name": display_name,
                    "created_at": created_at,
                    "promote": (
                        False
                        if is_unknown_place(display_name)
                        else place_has_flag(flags, PLACE_FLAG_PROMOTE)
                    ),
                    "avoid": (
                        False
                        if is_unknown_place(display_name)
                        else place_has_flag(flags, PLACE_FLAG_AVOID)
                    ),
                    "flags": int(flags),
                    "job_count": int(row_counts["job_count"]),
                    "not_viewed_count": int(row_counts["not_viewed_count"]),
                    "relevant_count": int(row_counts["relevant_count"]),
                    "not_relevant_count": int(row_counts["not_relevant_count"]),
                    "applied_count": int(row_counts["applied_count"]),
                    "interview_count": int(row_counts["interview_count"]),
                    "stopped_count": int(row_counts["stopped_count"]),
                    "alias_count": len(alias_list),
                }
            )
        return rows
    finally:
        conn.close()


def get_jobs_by_place(db_path: str, place: str, limit: int = 0) -> list[dict]:
    """Jobs whose place key matches the resolved place (alias or display)."""
    from .queries_listings import _JOB_SELECT_COLS
    from .queries_rows import _map_company_job_row

    normalized = str(place or "").strip()
    if not normalized:
        return []

    ref = resolve_place(db_path, normalized)
    if not ref.keys:
        return []

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        q = (
            f"SELECT {_JOB_SELECT_COLS}, category "
            "FROM jobs WHERE TRIM(COALESCE(place, '')) != '' "
            "ORDER BY applied DESC, relevance_score DESC, updated_at DESC"
        )
        cur.execute(q)
        rows = cur.fetchall()
        matched = []
        for row in rows:
            mapped = _map_company_job_row(row)
            job_key = place_alias_key(str(mapped.get("place") or ""))
            if job_key and job_key in ref.keys:
                matched.append(mapped)
        if limit and limit > 0:
            return matched[: int(limit)]
        return matched
    finally:
        conn.close()


__all__ = [
    "PlaceRef",
    "UNKNOWN_PLACE_DISPLAY",
    "is_unknown_place",
    "place_alias_key",
    "resolve_place",
    "resolve_place_cur",
    "place_for_operator_edit",
    "ensure_places_schema",
    "ensure_places_from_jobs",
    "list_place_catalog_rows",
    "list_place_alias_search_rows",
    "get_place_alias_raws",
    "get_place_job_ids",
    "count_place_jobs",
    "place_exists",
    "get_jobs_by_place",
]
