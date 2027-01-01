"""Job upsert, relevance, delete, source, and batch merge writes."""
from datetime import datetime, timezone

from .connection import _connect
from .mutations_pipeline import (
    _INTERVIEW_FIELDS_CLEAR,
)
from .utils import _provider_from_link, sanitize_job_title


def upsert_job(db_path: str, job: dict) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        position_link = job.get("position_link", "")
        source = job.get("source") or _provider_from_link(position_link)
        company = job.get("company", "")
        title = sanitize_job_title(job.get("title", ""))
        place = job.get("place", "")
        work_type = job.get("work_type", "Unknown")
        raw_text = job.get("raw_text", "")
        cur.execute(
            "SELECT 1 FROM jobs WHERE position_link=? LIMIT 1", (position_link,)
        )
        is_new_record = cur.fetchone() is None

        # New position_link inserts even when company+title already exist
        # (ADR-0018: distinct links stay distinct rows).
        if is_new_record:
            from .companies import resolve_company_cur

            cur.execute(
                """
                            INSERT INTO jobs (source, company, title, place, work_type, position_link, raw_text, created_at, updated_at)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    source,
                    company,
                    title,
                    place,
                    work_type,
                    position_link,
                    raw_text,
                    now,
                    now,
                ),
            )
            job_id = int(cur.lastrowid or 0)
            # Early viewed when catalog company has Avoid (same txn, before commit).
            from .companies_flag_bits import COMPANY_FLAG_AVOID, company_has_flag

            ref = resolve_company_cur(cur, company)
            if ref.id is not None and job_id > 0:
                cur.execute(
                    "SELECT COALESCE(flags, 0) FROM companies WHERE id=?",
                    (int(ref.id),),
                )
                flags_row = cur.fetchone()
                flags = int(flags_row[0] or 0) if flags_row else 0
                if company_has_flag(flags, COMPANY_FLAG_AVOID):
                    cur.execute(
                        "UPDATE jobs SET viewed=1, hidden=0, updated_at=? WHERE id=?",
                        (now, job_id),
                    )
            # Early viewed when catalog place has Avoid (same txn, before commit).
            from .places import resolve_place_cur
            from .places_flags import PLACE_FLAG_AVOID, place_has_flag

            place_ref = resolve_place_cur(cur, place)
            if place_ref.id is not None and job_id > 0:
                cur.execute(
                    "SELECT COALESCE(flags, 0) FROM places WHERE id=?",
                    (int(place_ref.id),),
                )
                place_flags_row = cur.fetchone()
                place_flags = int(place_flags_row[0] or 0) if place_flags_row else 0
                if place_has_flag(place_flags, PLACE_FLAG_AVOID):
                    cur.execute(
                        "UPDATE jobs SET viewed=1, hidden=0, updated_at=? WHERE id=?",
                        (now, job_id),
                    )
            conn.commit()
            return is_new_record

        cur.execute(
            """
            SELECT id, company, title, place, work_type, raw_text
            FROM jobs
            WHERE position_link=?
            LIMIT 1
            """,
            (position_link,),
        )
        existing = cur.fetchone()
        if existing:
            job_id = int(existing[0] or 0)
            merged_company = str(existing[1] or "") or company
            merged_title = sanitize_job_title(str(existing[2] or "") or title)
            merged_place = str(existing[3] or "")
            merged_work_type = str(existing[4] or "") or work_type
            merged_raw = str(existing[5] or "")

            provider_company = _provider_from_link(position_link)
            if company and (
                not merged_company
                or (provider_company and provider_company == company and merged_company != company)
            ):
                merged_company = company
            if title and (not merged_title or len(title) > len(merged_title)):
                merged_title = sanitize_job_title(title)
            if place and (not merged_place or merged_place.lower() == "unknown"):
                merged_place = place
            if work_type and (
                not merged_work_type or merged_work_type.lower() == "unknown"
            ):
                merged_work_type = work_type
            if len(raw_text) > len(merged_raw):
                merged_raw = raw_text

            if (
                merged_company != str(existing[1] or "")
                or merged_title != sanitize_job_title(str(existing[2] or ""))
                or merged_place != str(existing[3] or "")
                or merged_work_type != str(existing[4] or "")
                or merged_raw != str(existing[5] or "")
            ):
                cur.execute(
                    """
                    UPDATE jobs
                    SET source=?, company=?, title=?, place=?, work_type=?, raw_text=?, updated_at=?
                    WHERE id=?
                    """,
                    (
                        source,
                        merged_company,
                        merged_title,
                        merged_place,
                        merged_work_type or "Unknown",
                        merged_raw,
                        now,
                        job_id,
                    ),
                )
                conn.commit()
        return False
    finally:
        conn.close()



def update_jobs_relevance(db_path: str, updates: list[tuple[int, float, str, int, str]], prune_irrelevant: bool = False):
    from datetime import datetime, timezone
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        now = datetime.now(timezone.utc).isoformat()
        for rid, score, reason, relevant, category in updates:
            cur.execute(
                "UPDATE jobs SET relevance_score=?, relevance_reason=?, relevant=?, category=?, updated_at=? WHERE id=?",
                (score, reason, relevant, category, now, rid),
            )

        if prune_irrelevant:
            cur.execute("DELETE FROM jobs WHERE category='not relevant'")

        conn.commit()
    finally:
        conn.close()


def delete_jobs(db_path: str, rids: list[int]):
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        for rid in rids:
            cur.execute("DELETE FROM jobs WHERE id=?", (rid,))
            cur.execute("DELETE FROM job_skills WHERE job_id=?", (rid,))
        conn.commit()
    finally:
        conn.close()


def update_job_source(db_path: str, job_id: int, source: str):
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("UPDATE jobs SET source=? WHERE id=?", (source, job_id))
        conn.commit()
    finally:
        conn.close()



def batch_update_and_delete_jobs(db_path: str, updates: list[tuple], deletes: list[int]):
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        for u in updates:
            # (company, title, place, work_type, raw_text, viewed, applied, hidden, updated_at, id)
            company, title, place, work_type, raw_text, viewed, applied, hidden, updated_at, job_id = u
            viewed = int(viewed or 0)
            applied = int(applied or 0)
            hidden = 0 if viewed == 1 or applied == 1 else int(hidden or 0)
            params = (
                company,
                title,
                place,
                work_type,
                raw_text,
                viewed,
                applied,
                hidden,
                updated_at,
                job_id,
            )
            if applied == 0:
                cur.execute(
                    "UPDATE jobs SET company=?, title=?, place=?, work_type=?, raw_text=?, "
                    f"viewed=?, applied=?, hidden=?, {_INTERVIEW_FIELDS_CLEAR}, updated_at=? WHERE id=?",
                    params,
                )
            else:
                cur.execute(
                    "UPDATE jobs SET company=?, title=?, place=?, work_type=?, raw_text=?, "
                    "viewed=?, applied=?, hidden=?, updated_at=? WHERE id=?",
                    params,
                )
        for rid in deletes:
            cur.execute("DELETE FROM jobs WHERE id=?", (rid,))
        conn.commit()
    finally:
        conn.close()
