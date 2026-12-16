"""Sync external job portals into the SQLite jobs table."""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from typing import Any

from spejder.db import ensure_db
from spejder.jobs.ingestion import ingest_entries_to_db
from spejder.parsers.itday_portal import fetch_itday_portal_entries
from spejder.parsers.state_of_denmark_portal import (
    MembershipSessionRejected,
    clear_persisted_session,
    default_membership_auth,
    load_persisted_session,
)
from spejder.parsers.state_of_denmark_portal import (
    enrich_detail as sod_enrich_detail,
)
from spejder.parsers.state_of_denmark_portal import (
    fetch_listings as sod_fetch_listings,
)

# Widest board defaults (careers.state-of-denmark.com job-search query semantics).
SOD_WIDEST_DEFAULT_FILTERS: dict[str, str] = {
    "search": "",
    "sector": "all",
    "jobtype": "",
    "region": "",
    "jobtitles": "all",
}

_PORTAL_IDLE: dict[str, object] = {
    "processed": 0,
    "inserted_new": 0,
    "skipped_existing": 0,
    "found": 0,
}


def sync_itday_portal(
    db_path: str,
    *,
    entry_transform: Callable[[dict], dict] | None = None,
    enabled: bool = True,
) -> dict[str, object]:
    if not enabled:
        print("IT-DAY portal sync: not enabled in profile")
        return {
            **_PORTAL_IDLE,
            "skipped_disabled": True,
        }
    ensure_db(db_path)
    try:
        entries = fetch_itday_portal_entries()
    except RuntimeError as exc:
        print(f"IT-DAY portal sync skipped: {exc}")
        return {
            **_PORTAL_IDLE,
            "error": str(exc),
        }

    stats = ingest_entries_to_db(
        db_path,
        entries,
        entry_transform=entry_transform,
    )
    stats["found"] = len(entries)
    print(
        "IT-DAY portal sync: "
        f"found={stats.get('found', 0)}, "
        f"inserted_new={stats.get('inserted_new', 0)}, "
        f"skipped_existing={stats.get('skipped_existing', 0)}"
    )
    return stats


def _sod_login(
    membership_auth: Any,
    *,
    unattended: bool,
) -> Any:
    """Open → wait → persist. Propagates ``RuntimeError`` from open/wait/persist."""
    membership_auth.open_browser_login(unattended=unattended)
    usable_session = membership_auth.wait_for_usable_session(unattended=unattended)
    if usable_session is None:
        return None
    membership_auth.persist_session(usable_session)
    return usable_session


def _sod_login_contained(
    membership_auth: Any,
    *,
    unattended: bool,
) -> tuple[Any, str | None]:
    """Like ``_sod_login`` but maps ``RuntimeError`` to ``(None, error)``."""
    try:
        return _sod_login(membership_auth, unattended=unattended), None
    except RuntimeError as exc:
        return None, str(exc)


def sync_state_of_denmark_portal(
    db_path: str,
    *,
    enabled: bool = True,
    session: Any = None,
    session_rejected: bool = False,
    membership_auth: Any = None,
    fetch_listings: Callable[..., list[dict]] | None = None,
    enrich_detail: Callable[..., dict] | None = None,
    unattended: bool = False,
    entry_transform: Callable[[dict], dict] | None = None,
) -> dict[str, object]:
    """Fetch State of Denmark listings and ingest via the shared portal path.

    Injectables (`session`, `session_rejected`, `membership_auth`,
    `fetch_listings`, `enrich_detail`, `unattended`) support hermetic tests.
    When omitted, parser defaults are used (local session file, 15‑minute
    login wait, board listing/detail fetch). When disabled, skip fetch/ingest.
    When the session is missing or rejected, membership auth opens a real
    browser login, waits for a usable session, and persists it when obtained
    (attended and unattended alike — never a quiet no-login skip).
    Listing fetch ``RuntimeError`` and login ``RuntimeError`` (e.g. no
    controlled browser) return idle + ``error`` (IT-DAY parity; do not abort
    the sync pipeline). Auth failure (401 / login wall) clears the bad session
    and re-enters open → wait → persist once.
    """
    if not enabled:
        print("State of Denmark portal sync: not enabled in profile")
        return {
            **_PORTAL_IDLE,
            "skipped_disabled": True,
        }

    if membership_auth is None:
        membership_auth = default_membership_auth()
    if fetch_listings is None:
        fetch_listings = sod_fetch_listings
    if enrich_detail is None:
        enrich_detail = sod_enrich_detail

    usable_session = session if (session is not None and not session_rejected) else None
    if usable_session is None and not session_rejected:
        usable_session = load_persisted_session()
    if usable_session is None:
        usable_session, login_error = _sod_login_contained(
            membership_auth, unattended=unattended
        )
        if login_error is not None:
            print(f"State of Denmark portal sync skipped: {login_error}")
            return {
                **_PORTAL_IDLE,
                "error": login_error,
                "quiet_no_login_failure": False,
            }
        if usable_session is None:
            print("State of Denmark portal sync: no usable session after login wait")
            return {
                **_PORTAL_IDLE,
                "quiet_no_login_failure": False,
            }

    ensure_db(db_path)
    listings: list[dict] | None = None
    for attempt in (0, 1):
        try:
            listings = fetch_listings(
                session=usable_session,
                filters=dict(SOD_WIDEST_DEFAULT_FILTERS),
            )
            break
        except MembershipSessionRejected as exc:
            print(f"State of Denmark portal sync: session rejected ({exc})")
            clear_persisted_session()
            if attempt >= 1:
                return {
                    **_PORTAL_IDLE,
                    "quiet_no_login_failure": False,
                    "error": str(exc),
                }
            usable_session, login_error = _sod_login_contained(
                membership_auth, unattended=unattended
            )
            if login_error is not None:
                print(f"State of Denmark portal sync skipped: {login_error}")
                return {
                    **_PORTAL_IDLE,
                    "error": login_error,
                    "quiet_no_login_failure": False,
                }
            if usable_session is None:
                print(
                    "State of Denmark portal sync: no usable session after re-login wait"
                )
                return {
                    **_PORTAL_IDLE,
                    "quiet_no_login_failure": False,
                }
        except RuntimeError as exc:
            print(f"State of Denmark portal sync skipped: {exc}")
            return {
                **_PORTAL_IDLE,
                "error": str(exc),
            }

    entries: list[dict] = []
    for raw in listings or []:
        entry = dict(raw)
        # Keep listing row when detail enrichment fails.
        with contextlib.suppress(Exception):
            entry = enrich_detail(entry, session=usable_session)
        entries.append(entry)

    stats = ingest_entries_to_db(
        db_path,
        entries,
        entry_transform=entry_transform,
    )
    stats["found"] = len(entries)
    print(
        "State of Denmark portal sync: "
        f"found={stats.get('found', 0)}, "
        f"inserted_new={stats.get('inserted_new', 0)}, "
        f"skipped_existing={stats.get('skipped_existing', 0)}"
    )
    return stats
