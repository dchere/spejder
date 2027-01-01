"""Pipeline mutations: viewed/applied/hidden/interview/feedback."""
from datetime import datetime, timezone

from .connection import _connect

_INTERVIEW_FIELDS_CLEAR = (
    "on_interview=0, interview_stopped=0, company_feedback=NULL, "
    "cover_letter=NULL, cover_letter_requested=0, applied_at=NULL"
)
# Clears hidden when merge/batch writes viewed=1 or applied=1 (placeholders: viewed, applied).
_HIDDEN_CLEAR_IF_VIEWED_OR_APPLIED = (
    "hidden=CASE WHEN ? = 1 OR ? = 1 THEN 0 ELSE hidden END"
)


def _job_company_raw(cur, job_id: int) -> str:
    cur.execute("SELECT company FROM jobs WHERE id=?", (int(job_id),))
    row = cur.fetchone()
    return str(row[0] or "") if row else ""


def _job_company_and_place_raw(cur, job_id: int) -> tuple[str, str]:
    cur.execute("SELECT company, place FROM jobs WHERE id=?", (int(job_id),))
    row = cur.fetchone()
    if not row:
        return "", ""
    return str(row[0] or ""), str(row[1] or "")


def _auto_promote_for_company_raw(db_path: str, company_raw: str) -> None:
    text = (company_raw or "").strip()
    if not text:
        return
    from .companies_flags import auto_promote_if_untouched, ensure_company_for_raw

    company_id = ensure_company_for_raw(db_path, text)
    if company_id is not None:
        auto_promote_if_untouched(db_path, company_id)


def _auto_clear_promote_for_company_raw(db_path: str, company_raw: str) -> None:
    text = (company_raw or "").strip()
    if not text:
        return
    from .companies import resolve_company
    from .companies_flags import auto_clear_promote_if_untouched_and_idle

    ref = resolve_company(db_path, text)
    if ref.id is not None:
        auto_clear_promote_if_untouched_and_idle(db_path, int(ref.id))


def _auto_promote_for_place_raw(db_path: str, place_raw: str) -> None:
    text = (place_raw or "").strip()
    if not text:
        return
    from .places import is_unknown_place
    from .places_flags import ensure_place_for_raw
    from .places_flags_auto import auto_promote_if_untouched

    if is_unknown_place(text):
        return
    place_id = ensure_place_for_raw(db_path, text)
    if place_id is not None:
        auto_promote_if_untouched(db_path, place_id)


def _auto_clear_promote_for_place_raw(db_path: str, place_raw: str) -> None:
    text = (place_raw or "").strip()
    if not text:
        return
    from .places import resolve_place
    from .places_flags_auto import auto_clear_promote_if_untouched_and_idle

    ref = resolve_place(db_path, text)
    if ref.id is not None:
        auto_clear_promote_if_untouched_and_idle(db_path, int(ref.id))


def set_job_feedback(db_path: str, job_id: int, signal: str) -> bool:
    normalized = (signal or "").strip().lower()
    if normalized not in {"relevant", "not relevant"}:
        raise ValueError(f"Unsupported signal: {signal}")

    relevant = 1 if normalized == "relevant" else 0
    now = datetime.now(timezone.utc).isoformat()
    company_raw = ""
    place_raw = ""

    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        if normalized == "not relevant":
            company_raw, place_raw = _job_company_and_place_raw(cur, job_id)
            # Leaving applied clears soft-hide; non-applied soft-hide is kept.
            cur.execute(
                f"""
                UPDATE jobs
                SET relevant=?, category=?, relevance_reason=?,
                    hidden=CASE WHEN applied=1 THEN 0 ELSE hidden END,
                    applied=0, {_INTERVIEW_FIELDS_CLEAR}, updated_at=?
                WHERE id=?
                """,
                (
                    relevant,
                    normalized,
                    f"manual_feedback={normalized}",
                    now,
                    int(job_id),
                ),
            )
        else:
            cur.execute(
                """
                UPDATE jobs
                SET relevant=?, category=?, relevance_reason=?, updated_at=?
                WHERE id=?
                """,
                (
                    relevant,
                    normalized,
                    f"manual_feedback={normalized}",
                    now,
                    int(job_id),
                ),
            )
        conn.commit()
        ok = cur.rowcount > 0
    finally:
        conn.close()
    if ok and normalized == "not relevant":
        _auto_clear_promote_for_company_raw(db_path, company_raw)
        _auto_clear_promote_for_place_raw(db_path, place_raw)
    return ok


def set_job_viewed(db_path: str, job_id: int, viewed: bool) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    viewed_int = 1 if viewed else 0
    company_raw = ""
    place_raw = ""
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        if viewed_int == 0:
            company_raw, place_raw = _job_company_and_place_raw(cur, job_id)
            # Leaving applied clears soft-hide; non-applied soft-hide is kept.
            cur.execute(
                f"""
                UPDATE jobs
                SET viewed=0, hidden=CASE WHEN applied=1 THEN 0 ELSE hidden END,
                    applied=0, {_INTERVIEW_FIELDS_CLEAR}, updated_at=?
                WHERE id=?
                """,
                (now, int(job_id)),
            )
        else:
            cur.execute(
                "UPDATE jobs SET viewed=1, hidden=0, updated_at=? WHERE id=?",
                (now, int(job_id)),
            )
        conn.commit()
        ok = cur.rowcount > 0
    finally:
        conn.close()
    if ok and viewed_int == 0:
        _auto_clear_promote_for_company_raw(db_path, company_raw)
        _auto_clear_promote_for_place_raw(db_path, place_raw)
    return ok


def set_job_applied(db_path: str, job_id: int, applied: bool) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    applied_int = 1 if applied else 0
    company_raw = ""
    place_raw = ""
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        company_raw, place_raw = _job_company_and_place_raw(cur, job_id)
        if applied_int == 1:
            cur.execute(
                """
                UPDATE jobs
                SET applied=1, viewed=1, hidden=0, relevant=1, category='relevant',
                    relevance_reason='manual_feedback=relevant',
                    applied_at=COALESCE(applied_at, ?), updated_at=?
                WHERE id=?
                """,
                (now, now, int(job_id)),
            )
        else:
            cur.execute(
                f"""
                UPDATE jobs
                SET applied=0, hidden=0, {_INTERVIEW_FIELDS_CLEAR}, updated_at=?
                WHERE id=?
                """,
                (now, int(job_id)),
            )
        conn.commit()
        ok = cur.rowcount > 0
    finally:
        conn.close()
    if ok:
        if applied_int == 1:
            _auto_promote_for_company_raw(db_path, company_raw)
            _auto_promote_for_place_raw(db_path, place_raw)
        else:
            _auto_clear_promote_for_company_raw(db_path, company_raw)
            _auto_clear_promote_for_place_raw(db_path, place_raw)
    return ok


def set_job_hidden(db_path: str, job_id: int, hidden: bool) -> bool:
    """Soft-hide only: flip `hidden` without clearing viewed/applied/interview."""
    now = datetime.now(timezone.utc).isoformat()
    hidden_int = 1 if hidden else 0
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET hidden=?, updated_at=? WHERE id=?",
            (hidden_int, now, int(job_id)),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def set_job_on_interview(db_path: str, job_id: int, on_interview: bool) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    on_interview_int = 1 if on_interview else 0
    company_raw = ""
    place_raw = ""
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        if on_interview_int == 1:
            company_raw, place_raw = _job_company_and_place_raw(cur, job_id)
            cur.execute(
                """
                UPDATE jobs
                SET on_interview=1, interview_stopped=0, updated_at=?
                WHERE id=? AND applied=1
                """,
                (now, int(job_id)),
            )
        else:
            cur.execute(
                "UPDATE jobs SET on_interview=0, updated_at=? WHERE id=?",
                (now, int(job_id)),
            )
        conn.commit()
        ok = cur.rowcount > 0
    finally:
        conn.close()
    if ok and on_interview_int == 1:
        _auto_promote_for_company_raw(db_path, company_raw)
        _auto_promote_for_place_raw(db_path, place_raw)
    return ok


def set_job_interview_stopped(db_path: str, job_id: int, stopped: bool) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    stopped_int = 1 if stopped else 0
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        if stopped_int == 1:
            cur.execute(
                """
                UPDATE jobs
                SET interview_stopped=1, on_interview=0, updated_at=?
                WHERE id=? AND applied=1
                """,
                (now, int(job_id)),
            )
        else:
            cur.execute(
                "UPDATE jobs SET interview_stopped=0, updated_at=? WHERE id=?",
                (now, int(job_id)),
            )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()


def set_job_company_feedback(db_path: str, job_id: int, feedback: str) -> bool:
    now = datetime.now(timezone.utc).isoformat()
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            UPDATE jobs SET company_feedback=?, updated_at=?
            WHERE id=? AND applied=1 AND interview_stopped=1
            """,
            (feedback, now, int(job_id)),
        )
        conn.commit()
        return cur.rowcount > 0
    finally:
        conn.close()
