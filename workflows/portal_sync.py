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
    browser_profile_dir,
    clear_persisted_session,
    controlled_browser_tools_ready,
    default_membership_auth,
    load_persisted_session,
    session_has_live_page_content,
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


def _sod_browser_open_kwargs(membership_auth: Any) -> dict[str, Any]:
    """Persistent non-anonymous durable profile kwargs for ``open_browser_login``.

    Prefer the auth object's configured dirs/markers; fall back to the workspace
    browser profile so hermetic fakes still record a durable open path.
    """
    profile_dir = None
    for attr in (
        "user_data_dir",
        "browser_profile_dir",
        "persistent_user_data_dir",
        "profile_dir",
        "persistent_profile_dir",
    ):
        raw = getattr(membership_auth, attr, None)
        if raw is None or not str(raw).strip():
            continue
        profile_dir = str(raw).strip()
        break
    if profile_dir is None:
        profile_dir = browser_profile_dir()
    persistent = True
    if hasattr(membership_auth, "persistent_profile"):
        persistent = bool(membership_auth.persistent_profile)
    elif hasattr(membership_auth, "use_persistent_profile"):
        persistent = bool(membership_auth.use_persistent_profile)
    anonymous = bool(getattr(membership_auth, "anonymous", False))
    return {
        "persistent_profile": persistent,
        "anonymous": anonymous,
        "user_data_dir": profile_dir,
        "browser_profile_dir": profile_dir,
    }


def _sod_emit_status(
    message: str,
    *,
    on_status_message: Callable[[str], None] | None = None,
    on_status: Callable[[str], None] | None = None,
) -> None:
    """Push a report/dashboard status line for this portal login/fetch."""
    if on_status_message is not None:
        on_status_message(message)
    if on_status is not None:
        on_status(message)


# ADR-0016 S4 report/dashboard login sub-stages (exact product language).
_SOD_LOGIN_STAGE_OPENING = "opening login"
_SOD_LOGIN_STAGE_WAITING = "waiting for login"
_SOD_LOGIN_STAGE_HARVESTING = "harvesting session"
_SOD_LOGIN_FAILURE_STATUS = (
    "State of Denmark login failed: membership wall not cleared after wait"
)
# ADR-0016 S5: missing optional SoD controlled-browser tools (report/dashboard).
_SOD_MISSING_BROWSER_TOOLS_WARNING = (
    "State of Denmark: optional controlled-browser tools are missing — "
    "install them with source .venv/bin/activate then "
    "pip install playwright && playwright install chromium, "
    "or turn the State of Denmark checkbox off"
)


def _sod_browser_page_content_session(membership_auth: Any) -> dict[str, Any]:
    """Past-wall session for browser page-content fetch (no cookie→HTTP)."""
    builder = getattr(membership_auth, "_browser_content_session", None)
    if callable(builder):
        try:
            built = builder()
            if isinstance(built, dict) and built.get("browser_page_content"):
                return built
        except Exception:
            pass
    return {
        "past_membership_wall": True,
        "browser_page_content": True,
    }


def _sod_harvest_failure_board_usable(membership_auth: Any, error_text: str) -> bool:
    """True when cookie harvest failed but board content can still be read."""
    low = (error_text or "").lower()
    if "harvest" not in low and "permission" not in low:
        return False
    if bool(getattr(membership_auth, "past_wall_with_board_content", False)):
        return True
    # Product auth may expose a past-wall page URL after a blocked harvest.
    for attr in ("_playwright_page_url", "_chrome_cdp_page_url"):
        reader = getattr(membership_auth, attr, None)
        if not callable(reader):
            continue
        try:
            url = str(reader() or "")
        except Exception:
            continue
        if url and "/_hcms/mem/login" not in url.lower():
            return True
    return False


def _sod_login(
    membership_auth: Any,
    *,
    unattended: bool,
    on_status_message: Callable[[str], None] | None = None,
    on_status: Callable[[str], None] | None = None,
) -> Any:
    """Open → wait → persist. Propagates ``RuntimeError`` from open/wait/persist.

    Emits login sub-stages (opening / waiting / harvesting) for the report —
    never a single static opening line for the whole wait, and never a fetch
    sub-stage before a usable session exists.
    """
    _sod_emit_status(
        _SOD_LOGIN_STAGE_OPENING,
        on_status_message=on_status_message,
        on_status=on_status,
    )
    open_kwargs = _sod_browser_open_kwargs(membership_auth)
    membership_auth.open_browser_login(unattended=unattended, **open_kwargs)
    _sod_emit_status(
        _SOD_LOGIN_STAGE_WAITING,
        on_status_message=on_status_message,
        on_status=on_status,
    )
    usable_session = membership_auth.wait_for_usable_session(unattended=unattended)
    if usable_session is None:
        return None
    _sod_emit_status(
        _SOD_LOGIN_STAGE_HARVESTING,
        on_status_message=on_status_message,
        on_status=on_status,
    )
    membership_auth.persist_session(usable_session)
    return usable_session


def _sod_login_contained(
    membership_auth: Any,
    *,
    unattended: bool,
    on_status_message: Callable[[str], None] | None = None,
    on_status: Callable[[str], None] | None = None,
) -> tuple[Any, str | None]:
    """Like ``_sod_login`` but maps ``RuntimeError`` to ``(None, error)``.

    Cookie harvest / permission failure alone does not skip when the browser
    is past the wall with usable board content (ADR-0016) — continue with a
    browser page-content session instead.
    """
    try:
        return (
            _sod_login(
                membership_auth,
                unattended=unattended,
                on_status_message=on_status_message,
                on_status=on_status,
            ),
            None,
        )
    except RuntimeError as exc:
        error_text = str(exc)
        if _sod_harvest_failure_board_usable(membership_auth, error_text):
            session = _sod_browser_page_content_session(membership_auth)
            with contextlib.suppress(Exception):
                membership_auth.persist_session(session)
            return session, None
        # Other login failures must be visible on the report/dashboard —
        # distinct from any in-progress login wait status.
        _sod_emit_status(
            error_text,
            on_status_message=on_status_message,
            on_status=on_status,
        )
        return None, error_text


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
    on_status_message: Callable[[str], None] | None = None,
    on_status: Callable[[str], None] | None = None,
) -> dict[str, object]:
    """Fetch State of Denmark listings and ingest via the shared portal path.

    Injectables (`session`, `session_rejected`, `membership_auth`,
    `fetch_listings`, `enrich_detail`, `unattended`, `on_status_message`,
    `on_status`) support hermetic tests and report/dashboard stages.
    When omitted, parser defaults are used (local session file, 15‑minute
    login wait, board listing/detail fetch). When disabled, skip fetch/ingest
    (no extended-prerequisite check).
    When enabled, check ``controlled_browser_tools_ready`` before login/reopen;
    if missing → report/dashboard warning (``source .venv/bin/activate`` then
    ``pip install playwright && playwright install chromium``, or turn SoD
    off), return idle + ``skipped_missing_tools`` (not ``skipped_disabled``),
    no login window. When the session is missing or rejected, membership auth
    opens a real browser login, waits for a usable session, and persists it when
    obtained (attended and unattended alike — never a quiet no-login skip).
    Disk session JSON is a reopen aid only: Spejder reopens the durable
    profile (``reopen_for_board_fetch``) before product fetch, or re-enters
    login — flag/cookie-only JSON is never treated as a live page-content
    session. Listing fetch ``RuntimeError`` and login ``RuntimeError`` (e.g.
    no controlled browser / harvest-permission failure) return idle +
    ``error`` (IT-DAY parity; do not abort the sync pipeline) and surface the
    failure via ``on_status_message`` / ``on_status`` when provided. Auth
    failure (login wall) clears the bad session and re-enters open → wait →
    persist once. Fetch that cannot load board page content also clears
    unusable reopen state so the next sync is not stuck.
    """
    if not enabled:
        print("State of Denmark portal sync: not enabled in profile")
        return {
            **_PORTAL_IDLE,
            "skipped_disabled": True,
        }

    # Extended SoD-only prereq gate (ADR-0016 S5): before login / reopen.
    if not controlled_browser_tools_ready():
        print(_SOD_MISSING_BROWSER_TOOLS_WARNING)
        _sod_emit_status(
            _SOD_MISSING_BROWSER_TOOLS_WARNING,
            on_status_message=on_status_message,
            on_status=on_status,
        )
        return {
            **_PORTAL_IDLE,
            "skipped_missing_tools": True,
        }

    if membership_auth is None:
        membership_auth = default_membership_auth()
    if fetch_listings is None:
        fetch_listings = sod_fetch_listings
    if enrich_detail is None:
        enrich_detail = sod_enrich_detail

    usable_session = session if (session is not None and not session_rejected) else None
    if usable_session is None and not session_rejected:
        reopen_aid = load_persisted_session()
        if reopen_aid is not None:
            reopen = getattr(membership_auth, "reopen_for_board_fetch", None)
            if callable(reopen):
                try:
                    usable_session = reopen(reopen_aid)
                except Exception:
                    clear_persisted_session()
                    usable_session = None
            # Reopen aid alone is never fetch-ready.
            if usable_session is not None and not session_has_live_page_content(
                usable_session
            ):
                usable_session = None
    elif (
        usable_session is not None
        and not session_has_live_page_content(usable_session)
    ):
        # Injected flag/cookie-only session: try product reopen when available.
        # Hermetic FakeMembershipAuth has no reopen_for_board_fetch — keep the
        # injectable so mocked board fetch still works without a real browser.
        reopen = getattr(membership_auth, "reopen_for_board_fetch", None)
        if callable(reopen):
            try:
                live = reopen(usable_session)
                usable_session = (
                    live if session_has_live_page_content(live) else None
                )
            except Exception:
                clear_persisted_session()
                usable_session = None
    if usable_session is None:
        usable_session, login_error = _sod_login_contained(
            membership_auth,
            unattended=unattended,
            on_status_message=on_status_message,
            on_status=on_status,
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
            _sod_emit_status(
                _SOD_LOGIN_FAILURE_STATUS,
                on_status_message=on_status_message,
                on_status=on_status,
            )
            return {
                **_PORTAL_IDLE,
                "error": _SOD_LOGIN_FAILURE_STATUS,
                "quiet_no_login_failure": False,
            }

    ensure_db(db_path)
    # Fetch sub-stage only after a usable session — not during pre-session wait.
    _sod_emit_status(
        "Fetching listings",
        on_status_message=on_status_message,
        on_status=on_status,
    )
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
                error_text = str(exc)
                _sod_emit_status(
                    error_text,
                    on_status_message=on_status_message,
                    on_status=on_status,
                )
                return {
                    **_PORTAL_IDLE,
                    "quiet_no_login_failure": False,
                    "error": error_text,
                }
            usable_session, login_error = _sod_login_contained(
                membership_auth,
                unattended=unattended,
                on_status_message=on_status_message,
                on_status=on_status,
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
                _sod_emit_status(
                    _SOD_LOGIN_FAILURE_STATUS,
                    on_status_message=on_status_message,
                    on_status=on_status,
                )
                return {
                    **_PORTAL_IDLE,
                    "error": _SOD_LOGIN_FAILURE_STATUS,
                    "quiet_no_login_failure": False,
                }
        except RuntimeError as exc:
            error_text = str(exc)
            print(f"State of Denmark portal sync skipped: {error_text}")
            # Sticky reopen aid without a live browser must not poison later syncs.
            if "cannot load board page content" in error_text.lower():
                clear_persisted_session()
            # Clear fetch failure on report/dashboard (wrong page / load).
            _sod_emit_status(
                error_text,
                on_status_message=on_status_message,
                on_status=on_status,
            )
            return {
                **_PORTAL_IDLE,
                "error": error_text,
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
