"""ADR-0016 use-case tests: State of Denmark membership portal.

Integration / scenario tests only. Production seams expected via portal sync
(Profile checkbox gate, extended controlled-browser prerequisite gate, shared
portal → ingest, browser page-content listing + detail after the membership
wall, membership open/wait/persist). Missing seams fail as AssertionError
(not collection / import errors).

Hermetic auth: S3/S4/S5 inject controllable open/wait/persist fakes and fake
missing/ready browser-tool prerequisites — no real HubSpot passwords, network
login, or real Playwright/browser for the missing-tools failure path.
"""

from __future__ import annotations

import builtins
import importlib
import inspect
import os
import re
import sys
import tempfile
import unittest
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, Callable, Iterator, Optional
from unittest.mock import patch
from spejder.config import AppConfig
from spejder.db import ensure_db, upsert_job
from spejder.db.connection import _connect
from spejder.workflows.gui_sync import GuiSyncContext, run_inbox_sync


SOD_SOURCE = "State of Denmark"
SOD_LISTING_LINK = "https://careers.state-of-denmark.com/jobs/adr0016-one"
SOD_DETAIL_LINK = "https://careers.state-of-denmark.com/jobs/adr0016-one/detail"

# Operator-confirmed careers URLs (ADR-0016 — exact strings).
SOD_OPERATOR_LOGIN_OPEN_URL = (
    "https://careers.state-of-denmark.com/_hcms/mem/login?redirect_url=/job-search"
)
SOD_OPERATOR_JOB_SEARCH_URL = "https://careers.state-of-denmark.com/job-search"
SOD_OPERATOR_WIDEST_FETCH_URL = (
    "https://careers.state-of-denmark.com/job-search"
    "?search=&sector=all&jobtype=&region=&jobtitles=all"
)

# Widest board defaults (careers.state-of-denmark.com job-search query semantics).
WIDEST_DEFAULT_FILTERS = {
    "search": "",
    "sector": "all",
    "jobtype": "",
    "region": "",
    "jobtitles": "all",
}

THEN_S1_SUCCESS = (
    "Sync does not skip this portal as disabled; it enters this portal's "
    "sync path (including the extended-prerequisite check)"
)
THEN_S1_FAILURE = (
    "That portal is neither fetched nor ingested; Spejder does not run "
    "the extended-prerequisite check for this portal"
)
THEN_S2_SUCCESS = (
    "Listing and detail are read from the controlled browser's page content "
    "(not cookie→HTTP); fetch uses the maximum-wide / cleared-filters search, "
    "not the personalized default land page; that position is discovered from "
    "the listing; available posting/detail enrichment is applied; the new row "
    "enters via the same portal → ingest path as other portals"
)
THEN_S2_EMPTY = (
    "No new rows are ingested from this portal on that attempt; outcome is "
    "empty, not a fetch failure and not pretend success with invented rows"
)
THEN_S2_SECOND = (
    "Those positions are not inserted again as new rows; sync still uses the "
    "shared portal → ingest path"
)
THEN_S2_FAILURE = (
    "Clear failure status for this fetch (visible in the report/dashboard); "
    "no new rows from invented content; `inserted_new` for this portal is 0 "
    "with no invented rows"
)
THEN_S2_CONFLICT_DETAIL = (
    "That position is still discovered from the listing and continues on the "
    "shared ingest path without that detail enrichment"
)
THEN_S2_CONFLICT_HARVEST = (
    "This portal is not skipped solely because cookies could not be harvested; "
    "listing/detail still come from the controlled browser's page content "
    "when usable"
)
THEN_S3_SUCCESS = (
    "Real browser login opens using a persistent non-anonymous profile "
    "(not a throwaway anonymous profile); after the wall is cleared, listing "
    "and detail are read from the controlled browser's page content "
    "(not cookie→HTTP as the successful fetch); fetch then proceeds with "
    "maximum-wide / cleared-filters search, listing discovery, detail "
    "enrichment when available, and shared portal → ingest"
)
THEN_S3_FAILURE = (
    "No successful browser-content fetch for this portal from that wait; "
    "this portal does not ingest new rows on that attempt; status is a clear "
    "login failure, not a healthy in-progress wait"
)
THEN_S3_UNATTENDED = (
    "Spejder opens real browser login and waits; it does not skip this portal "
    "or finish that portal step as a quiet no-login failure"
)
THEN_S3_CONFLICT_HARVEST = (
    "Spejder does not skip this portal solely because cookies could not be "
    "harvested; it reads usable board content from the controlled browser "
    "when available and continues toward S2"
)
THEN_S4_SUCCESS = (
    "Report/dashboard shows the current login sub-stage as exactly one of: "
    "opening login, waiting for login, harvesting session (not a single "
    "static opening line for the whole wait). The fetch sub-stage appears "
    "only after the membership wall is cleared — not during the pre-wall "
    "login wait"
)
THEN_S4_FAILURE = (
    "Report/dashboard shows a clear failure status for this portal login, "
    "not an in-progress login wait status"
)
THEN_S5_SUCCESS = (
    "Spejder does not emit the missing-tools warning and does not skip "
    "this portal for missing tools; it opens controlled-browser membership "
    "login (S3 path)"
)
THEN_S5_FAILURE = (
    "Warning visible in the report/dashboard (not only a log line) that "
    "this portal's optional controlled-browser tools are missing and the "
    "operator can install them or turn the State of Denmark checkbox off; "
    "this portal is skipped for this run only; the login window is not "
    "opened; the rest of sync continues"
)

# ADR-0016 S4 / S3 login status product language (report/dashboard).
LOGIN_SUB_STAGES = (
    "opening login",
    "waiting for login",
    "harvesting session",
)

# Extended SoD-only controlled-browser prerequisite check (ADR-0016 S5 / S1).
_SOD_BROWSER_TOOLS_READY_NAMES = (
    "controlled_browser_tools_ready",
    "sod_controlled_browser_tools_ready",
    "sod_browser_tools_ready",
)

_MISSING_BROWSER_TOOLS_WARNING_RE = re.compile(
    r"(?:optional\s+)?(?:controlled[-\s]?browser\s+)?tools?\s+are\s+missing|"
    r"missing\s+(?:optional\s+)?(?:controlled[-\s]?browser\s+)?tools?|"
    r"controlled[-\s]?browser\s+tools?\s+missing|"
    r"install\s+(?:playwright|optional\s+(?:browser\s+)?tools?)",
    re.IGNORECASE,
)
_MISSING_TOOLS_OPERATOR_CHOICE_RE = re.compile(
    r"(?:install|turn\s+(?:the\s+)?(?:state\s+of\s+denmark\s+)?checkbox\s+off|"
    r"disable\s+(?:the\s+)?(?:state\s+of\s+denmark|sod)|"
    r"turn\s+.+?\s+off\s+in\s+profile)",
    re.IGNORECASE,
)
# Setup cue must start with activating the project venv, then the full
# ``pip install playwright && playwright install chromium`` chain (chromium
# required). Bare ``playwright install`` or pip-only is not enough.
_MISSING_TOOLS_VENV_BEFORE_PLAYWRIGHT_RE = re.compile(
    r"(?:source\s+(?:\S+/)?\.venv/bin/activate|"
    r"(?:activate|activating)\s+(?:the\s+)?"
    r"(?:project\s+)?(?:virtual\s+)?(?:environment|venv)\b)"
    r".{0,240}?"
    r"pip\s+install\s+playwright\s*&&\s*playwright\s+install\s+chromium",
    re.IGNORECASE | re.DOTALL,
)


def _portal_sync():
    try:
        return importlib.import_module("spejder.workflows.portal_sync")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0016: missing spejder.workflows.portal_sync "
            "(State of Denmark rides the existing portal → ingest path)"
        ) from exc


def _sod_parser():
    try:
        return importlib.import_module("spejder.parsers.state_of_denmark_portal")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0016: missing spejder.parsers.state_of_denmark_portal"
        ) from exc


def _find_sod_browser_tools_ready() -> tuple[Any, str, Callable[..., bool]] | None:
    """Locate the SoD-only extended controlled-browser prerequisite check."""
    for mod in (_portal_sync(), _sod_parser()):
        for name in _SOD_BROWSER_TOOLS_READY_NAMES:
            fn = getattr(mod, name, None)
            if callable(fn):
                return mod, name, fn
    return None


def _require_sod_browser_tools_ready(
    *, adr_label: str, then: str
) -> tuple[Any, str, Callable[..., bool]]:
    found = _find_sod_browser_tools_ready()
    if found is None:
        raise AssertionError(
            f"{adr_label}: {then} — Spejder must expose an SoD-only extended "
            "prerequisite check for optional controlled-browser tools "
            f"(one of {_SOD_BROWSER_TOOLS_READY_NAMES})"
        )
    return found


@contextmanager
def _sod_browser_tools_ready_override(
    ready: bool,
) -> Iterator[tuple[Any, str] | None]:
    """Inject ready/missing controlled-browser prereqs without a real browser."""
    found = _find_sod_browser_tools_ready()
    if found is None:
        yield None
        return
    mod, name, _fn = found
    with patch.object(mod, name, return_value=ready) as _mock:
        yield mod, name


# Old mid-flow RuntimeError when Chrome CDP is tried without Playwright
# (must NOT be the S5 report warning — Decision 5 / product lock).
_OLD_CHROME_FALLBACK_RUNTIMEERROR_RE = re.compile(
    r"install\s+Playwright.+or\s+Chrome/Chromium",
    re.IGNORECASE | re.DOTALL,
)


@contextmanager
def _hermetic_chrome_without_playwright() -> Iterator[None]:
    """Playwright import fails; ``_chrome_candidates`` still finds system Chrome.

    Does not patch ``controlled_browser_tools_ready`` itself — that is the
    product gate under test for the Chrome-without-Playwright S5 symptom.
    """
    sod = _sod_parser()
    removed: dict[str, Any] = {}
    for key in list(sys.modules):
        if key == "playwright" or key.startswith("playwright."):
            removed[key] = sys.modules.pop(key)
    real_import = builtins.__import__

    def _import(
        name: str,
        globals: Any = None,
        locals: Any = None,
        fromlist: Any = (),
        level: int = 0,
    ) -> Any:
        if name == "playwright" or name.startswith("playwright."):
            raise ImportError(
                "ADR-0016 S5 hermetic: Playwright absent "
                "(Chrome-without-Playwright symptom)"
            )
        return real_import(name, globals, locals, fromlist, level)

    try:
        with patch.object(
            sod,
            "_chrome_candidates",
            return_value=[
                "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
            ],
        ), patch("builtins.__import__", side_effect=_import):
            yield
    finally:
        sys.modules.update(removed)


def _is_missing_browser_tools_warning(text: Any) -> bool:
    """True for the report/dashboard missing optional browser-tools warning.

    Requires activate-venv cue then the full
    ``pip install playwright && playwright install chromium`` chain (chromium
    required), plus install-or-turn-SoD-off operator choice.
    """
    raw = str(text or "").strip()
    if not raw:
        return False
    if not _MISSING_BROWSER_TOOLS_WARNING_RE.search(raw):
        return False
    if not _MISSING_TOOLS_OPERATOR_CHOICE_RE.search(raw):
        return False
    if not _MISSING_TOOLS_VENV_BEFORE_PLAYWRIGHT_RE.search(raw):
        return False
    return True


def _normalize_status(text: Any) -> str:
    return " ".join(str(text or "").lower().split())


def _login_sub_stage(text: Any) -> str | None:
    """Return the named login sub-stage if ``text`` is exactly one of them."""
    normalized = _normalize_status(text)
    hits = [stage for stage in LOGIN_SUB_STAGES if stage in normalized]
    if len(hits) == 1:
        return hits[0]
    return None


def _is_static_opening_only_status(text: Any) -> bool:
    """True for a single static opening line (not a named login sub-stage)."""
    if _login_sub_stage(text) is not None:
        return False
    normalized = _normalize_status(text)
    static_markers = (
        "checking state of denmark",
        "opening controlled browser",
        "state of denmark: opening",
    )
    return any(marker in normalized for marker in static_markers)


def _is_fetch_sub_stage(text: Any) -> bool:
    """True when status looks like board fetch (not login / portal open)."""
    if _login_sub_stage(text) is not None:
        return False
    if _is_clear_login_failure_status(text):
        return False
    if _is_fetch_failure_status(text):
        return False
    if _is_static_opening_only_status(text):
        return False
    normalized = _normalize_status(text)
    return any(
        marker in normalized
        for marker in (
            "fetching listing",
            "fetch listings",
            "fetching jobs",
            "fetching positions",
            "enriching",
            "detail enrichment",
        )
    ) or (
        "fetch" in normalized
        and "login" not in normalized
        and "checking" not in normalized
    )


def _is_fetch_failure_status(text: Any) -> bool:
    """True when status is a clear board-fetch failure (not login wait)."""
    if _login_sub_stage(text) is not None:
        return False
    normalized = _normalize_status(text)
    has_fail = any(
        word in normalized
        for word in ("fail", "error", "denied", "blocked", "cannot", "unable")
    )
    if not has_fail:
        return False
    return any(
        marker in normalized
        for marker in (
            "fetch",
            "listing",
            "wrong page",
            "load",
            "board",
        )
    )


def _is_clear_login_failure_status(text: Any) -> bool:
    """True when status is a clear portal-login failure (not in-progress wait)."""
    if _login_sub_stage(text) is not None:
        return False
    normalized = _normalize_status(text)
    has_fail = any(
        word in normalized
        for word in ("fail", "error", "denied", "blocked", "cannot", "unable", "timeout")
    )
    if not has_fail:
        return False
    return any(
        marker in normalized
        for marker in (
            "login",
            "wall",
            "membership",
            "session",
            "auth",
            "sign in",
            "sign-in",
        )
    )


def _is_in_progress_login_wait_status(text: Any) -> bool:
    """True for an in-progress login wait sub-stage (not a clear failure)."""
    if _is_clear_login_failure_status(text):
        return False
    if _is_fetch_failure_status(text):
        return False
    return _login_sub_stage(text) is not None


def _source_uses_cookie_http(fn: Callable[..., Any]) -> bool:
    """True when a product fetch helper still bridges via cookie→HTTP."""
    try:
        src = inspect.getsource(fn)
    except (OSError, TypeError):
        return True
    markers = (
        "_fetch_html",
        "urlopen",
        "_cookie_header",
        "_request_headers",
        "Cookie",
    )
    return any(marker in src for marker in markers)


def _assert_product_listing_detail_from_browser_page_content(
    *, adr_label: str, then: str
) -> None:
    """Product listing/detail must be browser page content, not cookie→HTTP."""
    sod = _sod_parser()
    fetch_listings = getattr(sod, "fetch_listings", None)
    enrich_detail = getattr(sod, "enrich_detail", None)
    if fetch_listings is None or enrich_detail is None:
        raise AssertionError(f"{adr_label}: {then}")
    if _source_uses_cookie_http(fetch_listings):
        raise AssertionError(
            f"{adr_label}: {then} — listing must be read from the controlled "
            "browser's page content (not cookie→HTTP)"
        )
    if _source_uses_cookie_http(enrich_detail):
        raise AssertionError(
            f"{adr_label}: {then} — detail must be read from the controlled "
            "browser's page content (not cookie→HTTP)"
        )


def _assert_widest_not_personalized_land(*, adr_label: str, then: str) -> None:
    """Product listing URL is widest/cleared-filters, not personalized land."""
    sod = _sod_parser()
    search_url = getattr(sod, "_search_url", None)
    if search_url is None:
        raise AssertionError(f"{adr_label}: {then}")
    widest = search_url(None)
    if widest != SOD_OPERATOR_WIDEST_FETCH_URL:
        raise AssertionError(
            f"{adr_label}: {then} — maximum-wide / cleared-filters search must "
            f"be exactly {SOD_OPERATOR_WIDEST_FETCH_URL!r} (got {widest!r})"
        )
    if widest == SOD_OPERATOR_JOB_SEARCH_URL:
        raise AssertionError(
            f"{adr_label}: {then} — must not use the personalized default "
            f"job-search land page {SOD_OPERATOR_JOB_SEARCH_URL!r}"
        )


def _past_wall_browser_session() -> dict[str, Any]:
    """Hermetic past-membership-wall state for browser page-content fetch."""
    return {
        "past_membership_wall": True,
        "browser_page_content": True,
    }


_DURABLE_PROFILE_DIR_ATTRS = (
    "browser_profile_dir",
    "user_data_dir",
    "persistent_user_data_dir",
    "profile_dir",
    "persistent_profile_dir",
)


def _is_throwaway_temp_profile_path(path: Any) -> bool:
    """True for per-session mkdtemp / temp-root browser profiles."""
    text = str(path or "").strip()
    if not text:
        return True
    normalized = os.path.abspath(os.path.expanduser(text))
    temp_root = os.path.abspath(tempfile.gettempdir())
    if normalized == temp_root or normalized.startswith(temp_root + os.sep):
        return True
    base = os.path.basename(normalized).lower()
    if "spejder-sod-chrome-" in base:
        return True
    if base.startswith("tmp") and "spejder" in base:
        return True
    return False


def _profile_attr(obj: Any, name: str) -> Any:
    if isinstance(obj, dict):
        return obj.get(name)
    return getattr(obj, name, None)


def _durable_profile_dir(obj: Any) -> str | None:
    """Return a durable (non-throwaway) profile/user-data dir from auth or open kwargs.

    The first non-empty candidate wins; a throwaway temp path rejects (None).
    """
    for attr in _DURABLE_PROFILE_DIR_ATTRS:
        path = _profile_attr(obj, attr)
        if path is None or not str(path).strip():
            continue
        text = str(path).strip()
        if _is_throwaway_temp_profile_path(text):
            return None
        return text
    return None


def _explicitly_persistent_profile(obj: Any) -> bool:
    if bool(_profile_attr(obj, "anonymous")):
        return False
    if bool(_profile_attr(obj, "anonymous_profile")):
        return False
    if bool(_profile_attr(obj, "throwaway_profile")):
        return False
    if bool(_profile_attr(obj, "ephemeral_profile")):
        return False
    if bool(_profile_attr(obj, "persistent_profile")):
        return True
    if bool(_profile_attr(obj, "use_persistent_profile")):
        return True
    mode = str(_profile_attr(obj, "profile_mode") or "").strip().lower()
    return mode == "persistent"


def _auth_uses_persistent_non_anonymous_profile(auth: Any) -> bool:
    """True when login uses an explicitly persistent, non-anonymous durable profile.

    ``anonymous=False`` alone is not enough: require an explicit persistent
    marker and a durable (non-temp) user-data / profile directory.
    """
    if not _explicitly_persistent_profile(auth):
        return False
    if _durable_profile_dir(auth) is None:
        return False
    return True


def _open_kwargs_use_persistent_non_anonymous_profile(
    open_kwargs: dict[str, Any],
) -> bool:
    """True when open_browser_login recorded a durable non-anonymous profile."""
    return _auth_uses_persistent_non_anonymous_profile(open_kwargs)


def _report_dashboard_status_texts(
    stage_messages: list[tuple[str, str]],
) -> list[str]:
    return [str(message) for _stage_id, message in stage_messages]


def _require(mod: Any, name: str, *, adr_label: str, then: str) -> Any:
    obj = getattr(mod, name, None)
    if obj is None:
        raise AssertionError(f"{adr_label}: {then}")
    return obj


def _require_sod_sync(*, adr_label: str, then: str) -> Callable[..., dict[str, object]]:
    return _require(
        _portal_sync(),
        "sync_state_of_denmark_portal",
        adr_label=adr_label,
        then=then,
    )


def _require_sod_enabled_flag(*, adr_label: str, then: str) -> str:
    """Profile activation checkbox field for State of Denmark portal."""
    field_name = "state_of_denmark_portal_sync_enabled"
    if field_name not in AppConfig.model_fields:
        raise AssertionError(f"{adr_label}: {then}")
    return field_name


def _profile_with_sod(*, enabled: bool, adr_label: str, then: str) -> AppConfig:
    field = _require_sod_enabled_flag(adr_label=adr_label, then=then)
    return AppConfig(**{field: enabled})


def _is_widest_default_filters(filters: Any) -> bool:
    if not isinstance(filters, dict):
        return False
    for key, expected in WIDEST_DEFAULT_FILTERS.items():
        if key not in filters:
            return False
        if str(filters[key]).strip().lower() != str(expected).strip().lower():
            return False
    region = str(filters.get("region", "")).strip().lower()
    if region not in ("", "all"):
        return False
    return True


def _classify_fetch_via(session: Any, kwargs: dict[str, Any]) -> str:
    """Classify injectable fetch as browser page content vs cookie→HTTP."""
    if kwargs.get("browser") is not None:
        return "browser_page_content"
    if kwargs.get("page_content") is not None:
        return "browser_page_content"
    if kwargs.get("from_browser_page_content") is True:
        return "browser_page_content"
    if isinstance(session, dict):
        if session.get("browser_page_content") or session.get(
            "from_browser_page_content"
        ):
            return "browser_page_content"
        if session.get("past_membership_wall") and not _session_has_cookies(session):
            return "browser_page_content"
        if _session_has_cookies(session):
            return "cookie_http"
    if isinstance(session, str) and session.strip():
        return "cookie_http"
    return "other"


def _session_has_cookies(session: Any) -> bool:
    if not isinstance(session, dict):
        return False
    cookies = session.get("cookies")
    if isinstance(cookies, str) and cookies.strip():
        return True
    if isinstance(cookies, dict) and any(str(v).strip() for v in cookies.values()):
        return True
    if isinstance(cookies, list) and cookies:
        return True
    return False


def _fetch_job(db_path: str, link: str) -> Optional[dict[str, Any]]:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            "SELECT company, title, source, raw_text FROM jobs "
            "WHERE position_link=? LIMIT 1",
            (link,),
        )
        row = cur.fetchone()
    finally:
        conn.close()
    if row is None:
        return None
    return {
        "company": row[0],
        "title": row[1],
        "source": row[2],
        "raw_text": row[3],
    }


def _count_jobs(db_path: str, *, source: str | None = None) -> int:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        if source is None:
            cur.execute("SELECT COUNT(*) FROM jobs")
        else:
            cur.execute(
                "SELECT COUNT(*) FROM jobs WHERE source=?",
                (source,),
            )
        return int(cur.fetchone()[0])
    finally:
        conn.close()


class _FakeMembershipAuth:
    """Controllable open / wait / persist seam for hermetic S3/S4 tests."""

    def __init__(
        self,
        *,
        complete_login: bool = True,
        session: Any | None = None,
        harvest_permission_failure: bool = False,
        past_wall_with_board_content: bool = False,
        mid_wait_observer: Callable[[], None] | None = None,
    ) -> None:
        self.complete_login = complete_login
        self.session = (
            session
            if session is not None
            else _past_wall_browser_session()
        )
        self.harvest_permission_failure = harvest_permission_failure
        self.past_wall_with_board_content = past_wall_with_board_content
        self.mid_wait_observer = mid_wait_observer
        self.open_calls: list[dict[str, Any]] = []
        self.wait_calls: list[dict[str, Any]] = []
        self.persist_calls: list[Any] = []

    def open_browser_login(self, **kwargs: Any) -> None:
        recorded = dict(kwargs)
        # Surface durable-profile config from the auth object when open
        # kwargs omit it (factory-configured auth) so open_calls can assert.
        for attr in (
            *_DURABLE_PROFILE_DIR_ATTRS,
            "persistent_profile",
            "use_persistent_profile",
            "profile_mode",
            "anonymous",
            "anonymous_profile",
            "throwaway_profile",
            "ephemeral_profile",
        ):
            if attr in recorded:
                continue
            value = getattr(self, attr, None)
            if value is not None:
                recorded[attr] = value
        self.open_calls.append(recorded)

    def wait_for_usable_session(self, **kwargs: Any) -> Any:
        self.wait_calls.append(dict(kwargs))
        if self.mid_wait_observer is not None:
            self.mid_wait_observer()
        if self.harvest_permission_failure:
            # Cookies blocked. When past_wall_with_board_content is set, the
            # browser is past the wall with readable board content — product
            # must not skip solely for this raise (see Conflict rows).
            raise RuntimeError(
                "State of Denmark: harvest/permission failure "
                "(browser looks logged in; OS blocked session harvest)"
            )
        if self.complete_login:
            return self.session
        return None

    def persist_session(self, session: Any, **kwargs: Any) -> None:
        self.persist_calls.append(session)


class _FakeSodBoard:
    """Listing + detail seams that record filter args for widest-default checks."""

    def __init__(
        self,
        *,
        listings: list[dict[str, Any]] | None = None,
        detail_by_link: dict[str, dict[str, Any]] | None = None,
        detail_failures: set[str] | None = None,
        listing_failure: str | None = None,
    ) -> None:
        self.listings = list(listings or [])
        self.detail_by_link = dict(detail_by_link or {})
        self.detail_failures = set(detail_failures or [])
        self.listing_failure = listing_failure
        self.fetch_calls: list[dict[str, Any]] = []
        self.enrich_calls: list[str] = []

    def fetch_listings(self, *, session: Any, filters: Any = None, **kwargs: Any):
        via = _classify_fetch_via(session, kwargs)
        self.fetch_calls.append(
            {"session": session, "filters": filters, "via": via, **kwargs}
        )
        if self.listing_failure:
            raise RuntimeError(
                f"State of Denmark fetch failed: {self.listing_failure} "
                f"on wide listing (via={via})"
            )
        return [dict(item) for item in self.listings]

    def enrich_detail(self, entry: dict[str, Any], *, session: Any, **kwargs: Any):
        link = str(entry.get("position_link") or "")
        self.enrich_calls.append(link)
        if link in self.detail_failures:
            raise RuntimeError(f"detail unavailable for {link}")
        detail = self.detail_by_link.get(link)
        if detail is None:
            return dict(entry)
        merged = dict(entry)
        merged.update(detail)
        return merged


def _listing_entry(
    *,
    link: str = SOD_LISTING_LINK,
    company: str = "Agency One",
    title: str = "Policy Analyst",
    place: str = "Copenhagen",
) -> dict[str, Any]:
    return {
        "position_link": link,
        "company": company,
        "title": title,
        "place": place,
        "raw_text": f"{title} at {company} (listing)",
        "source": SOD_SOURCE,
        "detail_url": SOD_DETAIL_LINK,
    }


_ITDAY_IDLE = {
    "found": 0,
    "inserted_new": 0,
    "skipped_existing": 0,
    "processed": 0,
}


class Adr0016StateOfDenmarkPortalTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmpdir.name, "jobs.db")
        ensure_db(self.db_path)
        self.inbox_path = os.path.join(self._tmpdir.name, "inbox")
        os.makedirs(self.inbox_path, exist_ok=True)
        self.profile_path = os.path.join(self._tmpdir.name, "profile.json")
        with open(self.profile_path, "w", encoding="utf-8") as handle:
            handle.write("{}")
        # S2–S4 Given: extended prerequisites ready whenever the seam exists.
        self._prereq_ready_patcher = None
        found = _find_sod_browser_tools_ready()
        if found is not None:
            mod, name, _fn = found
            self._prereq_ready_patcher = patch.object(mod, name, return_value=True)
            self._prereq_ready_patcher.start()

    def tearDown(self) -> None:
        if self._prereq_ready_patcher is not None:
            self._prereq_ready_patcher.stop()
            self._prereq_ready_patcher = None
        self._tmpdir.cleanup()

    def _gui_context(
        self, *, sod_enabled: bool, adr_label: str, then: str
    ) -> GuiSyncContext:
        return GuiSyncContext(
            db_path=self.db_path,
            inbox_path=self.inbox_path,
            model_path="",
            profile_path=self.profile_path,
            runtime_profile=_profile_with_sod(
                enabled=sod_enabled, adr_label=adr_label, then=then
            ),
            cli_verbose=False,
            queue_dashboard_rebuild=lambda *, reason="": None,
            reload_runtime_profile=lambda: None,
            populate_missing_dashboard_skills=lambda *args, **kwargs: 0,
        )

    def _run_sod_sync(
        self,
        *,
        adr_label: str,
        then: str,
        enabled: bool = True,
        session: Any = None,
        auth: _FakeMembershipAuth | None = None,
        board: _FakeSodBoard | None = None,
        unattended: bool = False,
        session_rejected: bool = False,
        browser_tools_ready: bool = True,
        on_status_message: Callable[[str], None] | None = None,
        on_status: Callable[[str], None] | None = None,
    ) -> dict[str, object]:
        sync_fn = _require_sod_sync(adr_label=adr_label, then=then)
        board = board or _FakeSodBoard()
        auth = auth or _FakeMembershipAuth()
        if session is None and not session_rejected:
            session = _past_wall_browser_session()
        call_kw: dict[str, Any] = {
            "enabled": enabled,
            "session": session,
            "session_rejected": session_rejected,
            "membership_auth": auth,
            "fetch_listings": board.fetch_listings,
            "enrich_detail": board.enrich_detail,
            "unattended": unattended,
        }
        if on_status_message is not None:
            call_kw["on_status_message"] = on_status_message
        if on_status is not None:
            call_kw["on_status"] = on_status
        # S2–S4 Given: extended prerequisites ready (inject when the seam exists).
        with _sod_browser_tools_ready_override(browser_tools_ready):
            return sync_fn(self.db_path, **call_kw)

    def _assert_gui_passes_enabled(
        self,
        *,
        sod_enabled: bool,
        adr_label: str,
        then: str,
    ) -> None:
        sync_fn = _require_sod_sync(adr_label=adr_label, then=then)
        context = self._gui_context(
            sod_enabled=sod_enabled, adr_label=adr_label, then=then
        )
        with patch(
            "spejder.workflows.gui_sync.sync_itday_portal",
            return_value=dict(_ITDAY_IDLE),
        ), patch(
            "spejder.workflows.gui_sync.get_jobs_for_description_triage",
            return_value=[],
        ), patch(
            "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
            side_effect=lambda *a, **k: {
                **_ITDAY_IDLE,
                "skipped_disabled": not bool(k.get("enabled", True)),
            },
        ) as mock_sod:
            run_inbox_sync(context)
        self.assertTrue(
            mock_sod.called,
            msg=f"{adr_label}: {then}",
        )
        self.assertIs(
            mock_sod.call_args.kwargs.get("enabled"),
            sod_enabled,
            msg=f"{adr_label}: {then}",
        )
        # Keep sync_fn referenced so Dev wiring stays discoverable.
        self.assertTrue(callable(sync_fn))

    def _run_gui_sod_login_attempt(
        self,
        *,
        adr_label: str,
        then: str,
        auth: _FakeMembershipAuth,
        board: _FakeSodBoard | None = None,
        browser_tools_ready: bool = True,
    ) -> tuple[list[tuple[str, str]], dict[str, object]]:
        """Drive GUI sync through SoD login with injectable auth/board.

        Forwards ``on_status_message`` / ``on_status`` from GUI into the sync
        seam when present so mid-wait report/dashboard stages can surface.
        Extended prerequisites default ready (S3/S4 Given); S5 Failure passes
        ``browser_tools_ready=False``.
        """
        sync_fn = _require_sod_sync(adr_label=adr_label, then=then)
        board = board or _FakeSodBoard()
        stage_messages: list[tuple[str, str]] = []
        captured: dict[str, Any] = {}

        def _drive_gui_sod(*_a: Any, **kwargs: Any) -> dict[str, object]:
            if not bool(kwargs.get("enabled", True)):
                return {**_ITDAY_IDLE, "skipped_disabled": True}
            call_kw: dict[str, Any] = {
                "enabled": True,
                "session": None,
                "session_rejected": True,
                "membership_auth": auth,
                "fetch_listings": board.fetch_listings,
                "enrich_detail": board.enrich_detail,
                "unattended": bool(kwargs.get("unattended", False)),
            }
            for key in ("on_status_message", "on_status"):
                if key in kwargs:
                    call_kw[key] = kwargs[key]
            with _sod_browser_tools_ready_override(browser_tools_ready):
                stats = sync_fn(self.db_path, **call_kw)
            captured["stats"] = stats
            return stats

        context = replace(
            self._gui_context(sod_enabled=True, adr_label=adr_label, then=then),
            on_stage=lambda sid, msg: stage_messages.append((sid, msg)),
        )
        with patch(
            "spejder.workflows.gui_sync.sync_itday_portal",
            return_value=dict(_ITDAY_IDLE),
        ), patch(
            "spejder.workflows.gui_sync.get_jobs_for_description_triage",
            return_value=[],
        ), patch(
            "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
            side_effect=_drive_gui_sod,
        ):
            run_inbox_sync(context)
        return stage_messages, dict(captured.get("stats") or {})

    # --- S1 -----------------------------------------------------------------

    def test_s1_success_checkbox_on_enters_path_including_prereq_check(
        self,
    ) -> None:
        """ADR-0016 S1 Success: Sync does not skip this portal as disabled;
        it enters this portal's sync path (including the extended-prerequisite
        check).
        """
        adr = "ADR-0016 S1 Success"
        then = THEN_S1_SUCCESS
        board = _FakeSodBoard(listings=[_listing_entry()])
        mod, name, _fn = _require_sod_browser_tools_ready(adr_label=adr, then=then)
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        auth = _FakeMembershipAuth()

        with patch.object(mod, name, return_value=True) as mock_prereq:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=_past_wall_browser_session(),
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
            )

        self.assertFalse(bool(stats.get("skipped_disabled")), msg=f"{adr}: {then}")
        self.assertGreaterEqual(
            mock_prereq.call_count,
            1,
            msg=(
                f"{adr}: {then} — checkbox on must enter this portal's sync "
                "path including the extended-prerequisite check"
            ),
        )
        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        self.assertIsNotNone(
            _fetch_job(self.db_path, SOD_LISTING_LINK), msg=f"{adr}: {then}"
        )
        self._assert_gui_passes_enabled(
            sod_enabled=True, adr_label=adr, then=then
        )

    def test_s1_failure_checkbox_off_no_fetch_no_prereq_check(self) -> None:
        """ADR-0016 S1 Failure that matters: That portal is neither fetched
        nor ingested; Spejder does not run the extended-prerequisite check
        for this portal.
        """
        adr = "ADR-0016 S1 Failure that matters"
        then = THEN_S1_FAILURE
        board = _FakeSodBoard(listings=[_listing_entry()])
        before = _count_jobs(self.db_path)
        mod, name, _fn = _require_sod_browser_tools_ready(adr_label=adr, then=then)
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        auth = _FakeMembershipAuth()

        with patch.object(mod, name, return_value=True) as mock_prereq:
            stats = sync_fn(
                self.db_path,
                enabled=False,
                session=_past_wall_browser_session(),
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
            )

        self.assertTrue(bool(stats.get("skipped_disabled")), msg=f"{adr}: {then}")
        self.assertEqual(board.fetch_calls, [], msg=f"{adr}: {then}")
        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0), 0, msg=f"{adr}: {then}"
        )
        self.assertEqual(_count_jobs(self.db_path), before, msg=f"{adr}: {then}")
        self.assertIsNone(
            _fetch_job(self.db_path, SOD_LISTING_LINK), msg=f"{adr}: {then}"
        )
        self.assertEqual(
            mock_prereq.call_count,
            0,
            msg=(
                f"{adr}: {then} — checkbox off must not run the "
                "extended-prerequisite check for this portal"
            ),
        )
        self._assert_gui_passes_enabled(
            sod_enabled=False, adr_label=adr, then=then
        )

    # --- S2 -----------------------------------------------------------------

    def test_s2_success_browser_content_wide_fetch_enrich_shared_ingest(self) -> None:
        """ADR-0016 S2 Success: Listing and detail from controlled browser page
        content (not cookie→HTTP); maximum-wide / cleared-filters search, not
        personalized land page; listing discovery; detail enrichment; shared
        portal → ingest.
        """
        adr = "ADR-0016 S2 Success"
        then = THEN_S2_SUCCESS
        _assert_product_listing_detail_from_browser_page_content(
            adr_label=adr, then=then
        )
        _assert_widest_not_personalized_land(adr_label=adr, then=then)

        listing = _listing_entry()
        board = _FakeSodBoard(
            listings=[listing],
            detail_by_link={
                SOD_LISTING_LINK: {
                    "raw_text": (
                        "Policy Analyst at Agency One — full posting detail "
                        "ADR0016_ENRICHED"
                    ),
                }
            },
        )
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        portal_mod = _portal_sync()
        if not hasattr(portal_mod, "ingest_entries_to_db"):
            raise AssertionError(f"{adr}: {then}")

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=_past_wall_browser_session(),
                membership_auth=_FakeMembershipAuth(),
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board.fetch_calls[0].get("via"),
            "browser_page_content",
            msg=(
                f"{adr}: {then} — listing/detail must come from controlled "
                f"browser page content, not cookie→HTTP "
                f"(got via={board.fetch_calls[0].get('via')!r})"
            ),
        )
        self.assertTrue(
            _is_widest_default_filters(board.fetch_calls[0].get("filters")),
            msg=(
                f"{adr}: {then} — fetch must use maximum-wide / cleared-filters "
                "search, not the personalized default land page"
            ),
        )
        self.assertIn(SOD_LISTING_LINK, board.enrich_calls, msg=f"{adr}: {then}")
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        mock_ingest.assert_called()
        row = _fetch_job(self.db_path, SOD_LISTING_LINK)
        self.assertIsNotNone(row, msg=f"{adr}: {then}")
        assert row is not None
        self.assertEqual(row["source"], SOD_SOURCE, msg=f"{adr}: {then}")
        self.assertIn(
            "ADR0016_ENRICHED", row["raw_text"] or "", msg=f"{adr}: {then}"
        )

    def test_s2_empty_loaded_wide_listing_not_fetch_failure(self) -> None:
        """ADR-0016 S2 Empty: No new rows; outcome is empty, not a fetch
        failure and not pretend success with invented rows.
        """
        adr = "ADR-0016 S2 Empty"
        then = THEN_S2_EMPTY
        board = _FakeSodBoard(listings=[])
        before = _count_jobs(self.db_path)
        stage_messages: list[tuple[str, str]] = []

        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        stats = sync_fn(
            self.db_path,
            enabled=True,
            session=_past_wall_browser_session(),
            membership_auth=_FakeMembershipAuth(),
            fetch_listings=board.fetch_listings,
            enrich_detail=board.enrich_detail,
            unattended=False,
            on_status_message=lambda msg: stage_messages.append(("status", msg)),
        )

        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0), 0, msg=f"{adr}: {then}"
        )
        self.assertEqual(_count_jobs(self.db_path), before, msg=f"{adr}: {then}")
        self.assertFalse(
            bool(stats.get("error")),
            msg=(
                f"{adr}: {then} — outcome must be empty, not a fetch failure "
                f"(got error={stats.get('error')!r})"
            ),
        )
        status_texts = _report_dashboard_status_texts(stage_messages)
        fetch_failures = [
            text for text in status_texts if _is_fetch_failure_status(text)
        ]
        self.assertEqual(
            fetch_failures,
            [],
            msg=(
                f"{adr}: {then} — loaded wide listing with zero positions must "
                f"not surface a fetch failure (got {fetch_failures!r})"
            ),
        )
        self.assertIsNone(
            _fetch_job(self.db_path, SOD_LISTING_LINK),
            msg=f"{adr}: {then} — must not invent rows",
        )

    def test_s2_second_try_existing_not_reinserted_shared_path(self) -> None:
        """ADR-0016 S2 Second try: Those positions are not inserted again as
        new rows; sync still uses the shared portal → ingest path.
        """
        adr = "ADR-0016 S2 Second try"
        then = THEN_S2_SECOND
        listing = _listing_entry()
        upsert_job(
            self.db_path,
            {
                "position_link": listing["position_link"],
                "company": listing["company"],
                "title": listing["title"],
                "place": listing["place"],
                "raw_text": listing["raw_text"],
                "source": SOD_SOURCE,
            },
        )
        before = _count_jobs(self.db_path, source=SOD_SOURCE)
        board = _FakeSodBoard(listings=[listing])
        portal_mod = _portal_sync()
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        if not hasattr(portal_mod, "ingest_entries_to_db"):
            raise AssertionError(f"{adr}: {then}")

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=_past_wall_browser_session(),
                membership_auth=_FakeMembershipAuth(),
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0), 0, msg=f"{adr}: {then}"
        )
        self.assertGreaterEqual(
            int(stats.get("skipped_existing", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        mock_ingest.assert_called()
        self.assertEqual(
            _count_jobs(self.db_path, source=SOD_SOURCE),
            before,
            msg=f"{adr}: {then}",
        )

    def test_s2_failure_wrong_page_or_load_clear_failure_no_invented_rows(
        self,
    ) -> None:
        """ADR-0016 S2 Failure that matters: Clear failure status for this
        fetch (visible in the report/dashboard); no new rows from invented
        content; inserted_new for this portal is 0 with no invented rows.
        """
        adr = "ADR-0016 S2 Failure that matters"
        then = THEN_S2_FAILURE
        board = _FakeSodBoard(listing_failure="wrong page")
        before = _count_jobs(self.db_path)
        stage_messages: list[tuple[str, str]] = []

        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        stats = sync_fn(
            self.db_path,
            enabled=True,
            session=_past_wall_browser_session(),
            membership_auth=_FakeMembershipAuth(),
            fetch_listings=board.fetch_listings,
            enrich_detail=board.enrich_detail,
            unattended=False,
            on_status_message=lambda msg: stage_messages.append(("status", msg)),
        )

        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0), 0, msg=f"{adr}: {then}"
        )
        self.assertEqual(_count_jobs(self.db_path), before, msg=f"{adr}: {then}")
        self.assertIsNone(
            _fetch_job(self.db_path, SOD_LISTING_LINK),
            msg=f"{adr}: {then} — no invented rows",
        )
        self.assertTrue(
            bool(stats.get("error")),
            msg=(
                f"{adr}: {then} — wrong page / load failure must be a clear "
                f"fetch failure (got stats={stats!r})"
            ),
        )
        status_texts = _report_dashboard_status_texts(stage_messages)
        failure_on_report = [
            text for text in status_texts if _is_fetch_failure_status(text)
        ]
        self.assertTrue(
            failure_on_report,
            msg=(
                f"{adr}: {then} — report/dashboard must show a clear fetch "
                f"failure status for this fetch (got statuses={status_texts!r}, "
                f"error={stats.get('error')!r})"
            ),
        )

    def test_s2_conflict_detail_unusable_still_ingests_listing(self) -> None:
        """ADR-0016 S2 Conflict: That position is still discovered from the
        listing and continues on the shared ingest path without that detail
        enrichment.
        """
        adr = "ADR-0016 S2 Conflict"
        then = THEN_S2_CONFLICT_DETAIL
        listing = _listing_entry()
        board = _FakeSodBoard(
            listings=[listing],
            detail_failures={SOD_LISTING_LINK},
        )
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        portal_mod = _portal_sync()
        if not hasattr(portal_mod, "ingest_entries_to_db"):
            raise AssertionError(f"{adr}: {then}")

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=_past_wall_browser_session(),
                membership_auth=_FakeMembershipAuth(),
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertIn(SOD_LISTING_LINK, board.enrich_calls, msg=f"{adr}: {then}")
        mock_ingest.assert_called()
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        row = _fetch_job(self.db_path, SOD_LISTING_LINK)
        self.assertIsNotNone(row, msg=f"{adr}: {then}")
        assert row is not None
        self.assertNotIn(
            "ADR0016_ENRICHED", row["raw_text"] or "", msg=f"{adr}: {then}"
        )

    def test_s2_conflict_harvest_fail_still_browser_content_fetch(self) -> None:
        """ADR-0016 S2 Conflict: Portal is not skipped solely because cookies
        could not be harvested; listing/detail still come from controlled
        browser page content when usable.
        """
        adr = "ADR-0016 S2 Conflict"
        then = THEN_S2_CONFLICT_HARVEST
        listing = _listing_entry()
        board = _FakeSodBoard(
            listings=[listing],
            detail_by_link={
                SOD_LISTING_LINK: {"raw_text": "full posting ADR0016_ENRICHED"},
            },
        )
        # Past wall with usable board; cookie harvest blocked.
        auth = _FakeMembershipAuth(
            harvest_permission_failure=True,
            past_wall_with_board_content=True,
        )
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        portal_mod = _portal_sync()

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=None,
                session_rejected=True,
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertFalse(
            bool(stats.get("skipped_disabled")),
            msg=f"{adr}: {then}",
        )
        self.assertFalse(
            bool(stats.get("error")),
            msg=(
                f"{adr}: {then} — must not skip solely because cookies could "
                f"not be harvested (got error={stats.get('error')!r})"
            ),
        )
        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board.fetch_calls[0].get("via"),
            "browser_page_content",
            msg=f"{adr}: {then}",
        )
        mock_ingest.assert_called()
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        row = _fetch_job(self.db_path, SOD_LISTING_LINK)
        self.assertIsNotNone(row, msg=f"{adr}: {then}")

    # --- S3 -----------------------------------------------------------------

    def test_s3_success_browser_login_then_browser_content_fetch(self) -> None:
        """ADR-0016 S3 Success: Real browser login opens using a persistent
        non-anonymous profile; after the wall is cleared, listing and detail
        are read from controlled browser page content (not cookie→HTTP);
        maximum-wide / cleared-filters search; listing discovery; detail
        enrichment; shared portal → ingest.
        """
        adr = "ADR-0016 S3 Success"
        then = THEN_S3_SUCCESS
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        portal_mod = _portal_sync()
        if not hasattr(portal_mod, "ingest_entries_to_db"):
            raise AssertionError(f"{adr}: {then}")

        _assert_product_listing_detail_from_browser_page_content(
            adr_label=adr, then=then
        )
        _assert_widest_not_personalized_land(adr_label=adr, then=then)

        from spejder.parsers.state_of_denmark_portal import (
            SOD_LOGIN_URL,
            StateOfDenmarkMembershipAuth,
            runtime_membership_auth,
            _url_is_membership_login,
        )

        default_auth = StateOfDenmarkMembershipAuth()
        runtime_auth = runtime_membership_auth()
        for label, auth_obj in (
            ("StateOfDenmarkMembershipAuth()", default_auth),
            ("runtime_membership_auth()", runtime_auth),
        ):
            self.assertTrue(
                _auth_uses_persistent_non_anonymous_profile(auth_obj),
                msg=(
                    f"{adr}: {then} — {label} must open real browser login "
                    "using a persistent non-anonymous profile (not a "
                    "throwaway anonymous profile); need explicit persistent "
                    "marker and durable user-data/profile dir"
                ),
            )
            self.assertFalse(
                bool(getattr(auth_obj, "anonymous", False)),
                msg=f"{adr}: {then} — {label} must not be anonymous",
            )
            self.assertIsNotNone(
                _durable_profile_dir(auth_obj),
                msg=(
                    f"{adr}: {then} — {label} must expose a durable "
                    "(non-temp) user-data/profile dir"
                ),
            )
        for label, login_url in (
            ("SOD_LOGIN_URL", SOD_LOGIN_URL),
            (
                "StateOfDenmarkMembershipAuth().login_url",
                default_auth.login_url,
            ),
            (
                "runtime_membership_auth().login_url",
                runtime_auth.login_url,
            ),
        ):
            self.assertEqual(
                str(login_url),
                SOD_OPERATOR_LOGIN_OPEN_URL,
                msg=(
                    f"{adr}: {then} — login open must be exactly "
                    f"{SOD_OPERATOR_LOGIN_OPEN_URL!r} "
                    f"({label}={login_url!r})"
                ),
            )

        self.assertTrue(
            _url_is_membership_login(SOD_OPERATOR_LOGIN_OPEN_URL),
            msg=(
                f"{adr}: {then} — membership gate "
                f"{SOD_OPERATOR_LOGIN_OPEN_URL!r} remains the login wall"
            ),
        )
        for land_url in (
            SOD_OPERATOR_JOB_SEARCH_URL,
            SOD_OPERATOR_WIDEST_FETCH_URL,
        ):
            self.assertFalse(
                _url_is_membership_login(land_url),
                msg=(
                    f"{adr}: {then} — post-login land on {land_url!r} must "
                    f"clear the membership wall (not still on login)"
                ),
            )

        auth = _FakeMembershipAuth(
            complete_login=True,
            session=_past_wall_browser_session(),
        )
        listing = _listing_entry()
        board = _FakeSodBoard(
            listings=[listing],
            detail_by_link={
                SOD_LISTING_LINK: {
                    "raw_text": "full posting ADR0016_ENRICHED",
                }
            },
        )

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=None,
                session_rejected=True,
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertGreaterEqual(len(auth.open_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(len(auth.wait_calls), 1, msg=f"{adr}: {then}")
        self.assertTrue(
            any(
                _open_kwargs_use_persistent_non_anonymous_profile(call)
                for call in auth.open_calls
            ),
            msg=(
                f"{adr}: {then} — open_browser_login must record a persistent "
                f"non-anonymous durable profile "
                f"(got open_calls={auth.open_calls!r})"
            ),
        )
        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board.fetch_calls[0].get("via"),
            "browser_page_content",
            msg=(
                f"{adr}: {then} — after the wall is cleared, listing/detail "
                "must be read from controlled browser page content "
                "(not cookie→HTTP as the successful fetch)"
            ),
        )
        self.assertTrue(
            _is_widest_default_filters(board.fetch_calls[0].get("filters")),
            msg=f"{adr}: {then}",
        )
        self.assertIn(SOD_LISTING_LINK, board.enrich_calls, msg=f"{adr}: {then}")
        mock_ingest.assert_called()
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        row = _fetch_job(self.db_path, SOD_LISTING_LINK)
        self.assertIsNotNone(row, msg=f"{adr}: {then}")
        assert row is not None
        self.assertIn(
            "ADR0016_ENRICHED", row["raw_text"] or "", msg=f"{adr}: {then}"
        )

        # Same Then covers unattended/background GUI when login completes.
        auth2 = _FakeMembershipAuth(
            complete_login=True,
            session=_past_wall_browser_session(),
        )
        link2 = "https://careers.state-of-denmark.com/jobs/adr0016-two"
        board2 = _FakeSodBoard(
            listings=[
                _listing_entry(link=link2, title="Second Role"),
            ],
            detail_by_link={
                link2: {"raw_text": "second posting ADR0016_ENRICHED"},
            },
        )
        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest2:
            stats2 = sync_fn(
                self.db_path,
                enabled=True,
                session=None,
                session_rejected=True,
                membership_auth=auth2,
                fetch_listings=board2.fetch_listings,
                enrich_detail=board2.enrich_detail,
                unattended=True,
            )
        self.assertGreaterEqual(len(auth2.open_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(len(auth2.wait_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board2.fetch_calls[0].get("via"),
            "browser_page_content",
            msg=f"{adr}: {then}",
        )
        mock_ingest2.assert_called()
        self.assertGreaterEqual(
            int(stats2.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        row2 = _fetch_job(self.db_path, link2)
        self.assertIsNotNone(row2, msg=f"{adr}: {then}")
        assert row2 is not None
        self.assertIn(
            "ADR0016_ENRICHED", row2["raw_text"] or "", msg=f"{adr}: {then}"
        )

    def test_s3_failure_wait_ends_without_wall_clear_login_failure(self) -> None:
        """ADR-0016 S3 Failure that matters: No successful browser-content
        fetch; no new rows; status is a clear login failure, not a healthy
        in-progress wait.
        """
        adr = "ADR-0016 S3 Failure that matters"
        then = THEN_S3_FAILURE
        board = _FakeSodBoard(listings=[_listing_entry()])
        before = _count_jobs(self.db_path)
        auth = _FakeMembershipAuth(complete_login=False)

        stage_messages, stats = self._run_gui_sod_login_attempt(
            adr_label=adr, then=then, auth=auth, board=board
        )

        self.assertGreaterEqual(len(auth.open_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(len(auth.wait_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board.fetch_calls,
            [],
            msg=(
                f"{adr}: {then} — no successful browser-content fetch for "
                "this portal from that wait"
            ),
        )
        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0), 0, msg=f"{adr}: {then}"
        )
        self.assertEqual(_count_jobs(self.db_path), before, msg=f"{adr}: {then}")

        status_texts = _report_dashboard_status_texts(stage_messages)
        login_failures = [
            text for text in status_texts if _is_clear_login_failure_status(text)
        ]
        self.assertTrue(
            login_failures,
            msg=(
                f"{adr}: {then} — report/dashboard must show a clear login "
                f"failure status, not a healthy in-progress wait "
                f"(got statuses={status_texts!r}, error={stats.get('error')!r})"
            ),
        )
        # Final portal-login-related status must be that clear failure.
        login_related = [
            text
            for text in status_texts
            if _is_clear_login_failure_status(text)
            or _is_in_progress_login_wait_status(text)
            or _is_static_opening_only_status(text)
        ]
        self.assertTrue(login_related, msg=f"{adr}: {then}")
        final_login_status = login_related[-1]
        self.assertTrue(
            _is_clear_login_failure_status(final_login_status),
            msg=(
                f"{adr}: {then} — final report/dashboard status must be a "
                f"clear login failure, not an in-progress wait "
                f"(got {final_login_status!r})"
            ),
        )
        self.assertFalse(
            _is_in_progress_login_wait_status(final_login_status),
            msg=(
                f"{adr}: {then} — must not remain a healthy in-progress wait "
                f"(got {final_login_status!r})"
            ),
        )

    def test_s3_failure_unattended_opens_browser_and_waits(self) -> None:
        """ADR-0016 S3 Failure (unattended): Spejder opens real browser login
        and waits; it does not skip this portal or finish that portal step as
        a quiet no-login failure.
        """
        adr = "ADR-0016 S3 Failure (unattended)"
        then = THEN_S3_UNATTENDED
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        board = _FakeSodBoard(listings=[_listing_entry()])

        from spejder.parsers.state_of_denmark_portal import (
            StateOfDenmarkMembershipAuth,
            _ENV_LOGIN_WAIT,
            runtime_membership_auth,
        )

        saved_env = os.environ.pop(_ENV_LOGIN_WAIT, None)
        browser_open_attempted = {"called": False}
        captured: dict[str, Any] = {}

        def _fake_open_playwright(self: Any) -> bool:
            browser_open_attempted["called"] = True
            return True

        def _drive_gui_sod(*_a: Any, **kwargs: Any) -> dict[str, object]:
            auth = kwargs.get("membership_auth")
            captured["membership_auth"] = auth
            captured["unattended"] = kwargs.get("unattended")
            if not bool(kwargs.get("enabled", True)):
                return {**_ITDAY_IDLE, "skipped_disabled": True}
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=None,
                session_rejected=True,
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=bool(kwargs.get("unattended", False)),
            )
            captured["stats"] = stats
            return stats

        try:
            context = self._gui_context(
                sod_enabled=True, adr_label=adr, then=then
            )
            with patch.object(
                StateOfDenmarkMembershipAuth,
                "_open_playwright",
                _fake_open_playwright,
            ), patch.object(
                StateOfDenmarkMembershipAuth,
                "wait_for_usable_session",
                return_value=None,
            ) as mock_wait, patch(
                "spejder.workflows.gui_sync.sync_itday_portal",
                return_value=dict(_ITDAY_IDLE),
            ), patch(
                "spejder.workflows.gui_sync.get_jobs_for_description_triage",
                return_value=[],
            ), patch(
                "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
                side_effect=_drive_gui_sod,
            ):
                run_inbox_sync(context)

            auth = captured.get("membership_auth")
            self.assertIsNotNone(
                auth,
                msg=f"{adr}: {then} — GUI sync must pass membership_auth",
            )
            self.assertIs(
                captured.get("unattended"),
                True,
                msg=f"{adr}: {then}",
            )
            factory_auth = runtime_membership_auth()
            self.assertGreater(
                float(getattr(auth, "wait_seconds", 0) or 0),
                0.0,
                msg=(
                    f"{adr}: {then} — GUI/runtime membership auth wait must "
                    f"be > 0 so a real browser login opens (got "
                    f"{getattr(auth, 'wait_seconds', None)!r})"
                ),
            )
            self.assertGreater(
                float(factory_auth.wait_seconds),
                0.0,
                msg=(
                    f"{adr}: {then} — runtime_membership_auth() wait must "
                    f"be > 0 (got {factory_auth.wait_seconds!r})"
                ),
            )
            self.assertTrue(
                browser_open_attempted["called"],
                msg=(
                    f"{adr}: {then} — real browser open must be attempted "
                    "(not the zero-wait early return / immediate no-session)"
                ),
            )
            self.assertGreaterEqual(
                mock_wait.call_count,
                1,
                msg=(
                    f"{adr}: {then} — wait_for_usable_session must run "
                    "(opens real browser login and waits)"
                ),
            )
            stats = captured.get("stats") or {}
            self.assertFalse(
                bool(stats.get("skipped_disabled")), msg=f"{adr}: {then}"
            )
            self.assertFalse(
                bool(stats.get("quiet_no_login_failure")),
                msg=f"{adr}: {then}",
            )
            self.assertFalse(
                bool(board.fetch_calls),
                msg=f"{adr}: {then}",
            )
        finally:
            if saved_env is not None:
                os.environ[_ENV_LOGIN_WAIT] = saved_env

    def test_s3_conflict_harvest_fail_reads_browser_continues_toward_s2(
        self,
    ) -> None:
        """ADR-0016 S3 Conflict: Does not skip solely because cookies could
        not be harvested; reads usable board content from the controlled
        browser when available and continues toward S2.
        """
        adr = "ADR-0016 S3 Conflict"
        then = THEN_S3_CONFLICT_HARVEST
        listing = _listing_entry()
        board = _FakeSodBoard(
            listings=[listing],
            detail_by_link={
                SOD_LISTING_LINK: {"raw_text": "full posting ADR0016_ENRICHED"},
            },
        )
        auth = _FakeMembershipAuth(
            harvest_permission_failure=True,
            past_wall_with_board_content=True,
        )
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        portal_mod = _portal_sync()

        with patch.object(
            portal_mod,
            "ingest_entries_to_db",
            wraps=portal_mod.ingest_entries_to_db,
        ) as mock_ingest:
            stats = sync_fn(
                self.db_path,
                enabled=True,
                session=None,
                session_rejected=True,
                membership_auth=auth,
                fetch_listings=board.fetch_listings,
                enrich_detail=board.enrich_detail,
                unattended=False,
            )

        self.assertGreaterEqual(len(auth.open_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(len(auth.wait_calls), 1, msg=f"{adr}: {then}")
        self.assertFalse(
            bool(stats.get("error")),
            msg=(
                f"{adr}: {then} — must not skip solely because cookies could "
                f"not be harvested (got error={stats.get('error')!r})"
            ),
        )
        self.assertGreaterEqual(len(board.fetch_calls), 1, msg=f"{adr}: {then}")
        self.assertEqual(
            board.fetch_calls[0].get("via"),
            "browser_page_content",
            msg=f"{adr}: {then}",
        )
        mock_ingest.assert_called()
        self.assertGreaterEqual(
            int(stats.get("inserted_new", 0) or 0), 1, msg=f"{adr}: {then}"
        )
        self.assertIsNotNone(
            _fetch_job(self.db_path, SOD_LISTING_LINK), msg=f"{adr}: {then}"
        )

    # --- S4 -----------------------------------------------------------------

    def test_s4_success_login_sub_stage_not_static_no_fetch_during_wait(
        self,
    ) -> None:
        """ADR-0016 S4 Success: Report/dashboard shows the current login
        sub-stage as exactly one of: opening login, waiting for login,
        harvesting session (not a single static opening line for the whole
        wait). The fetch sub-stage appears only after the membership wall is
        cleared — not during the pre-wall login wait.
        """
        adr = "ADR-0016 S4 Success"
        then = THEN_S4_SUCCESS
        mid_wait_statuses: list[str] = []
        stage_messages_box: list[list[tuple[str, str]]] = [[]]

        def _observe_mid_wait() -> None:
            mid_wait_statuses[:] = _report_dashboard_status_texts(
                stage_messages_box[0]
            )

        auth = _FakeMembershipAuth(
            complete_login=True,
            session=_past_wall_browser_session(),
            mid_wait_observer=_observe_mid_wait,
        )
        board = _FakeSodBoard(
            listings=[_listing_entry()],
            detail_by_link={
                SOD_LISTING_LINK: {"raw_text": "full posting ADR0016_ENRICHED"},
            },
        )

        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        stage_messages: list[tuple[str, str]] = []
        stage_messages_box[0] = stage_messages
        captured: dict[str, Any] = {}

        def _drive_gui_sod(*_a: Any, **kwargs: Any) -> dict[str, object]:
            if not bool(kwargs.get("enabled", True)):
                return {**_ITDAY_IDLE, "skipped_disabled": True}
            call_kw: dict[str, Any] = {
                "enabled": True,
                "session": None,
                "session_rejected": True,
                "membership_auth": auth,
                "fetch_listings": board.fetch_listings,
                "enrich_detail": board.enrich_detail,
                "unattended": bool(kwargs.get("unattended", False)),
            }
            for key in ("on_status_message", "on_status"):
                if key in kwargs:
                    call_kw[key] = kwargs[key]
            stats = sync_fn(self.db_path, **call_kw)
            captured["stats"] = stats
            return stats

        context = replace(
            self._gui_context(sod_enabled=True, adr_label=adr, then=then),
            on_stage=lambda sid, msg: stage_messages.append((sid, msg)),
        )
        with patch(
            "spejder.workflows.gui_sync.sync_itday_portal",
            return_value=dict(_ITDAY_IDLE),
        ), patch(
            "spejder.workflows.gui_sync.get_jobs_for_description_triage",
            return_value=[],
        ), patch(
            "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
            side_effect=_drive_gui_sod,
        ):
            run_inbox_sync(context)

        self.assertGreaterEqual(len(auth.open_calls), 1, msg=f"{adr}: {then}")
        self.assertGreaterEqual(len(auth.wait_calls), 1, msg=f"{adr}: {then}")
        self.assertTrue(
            mid_wait_statuses,
            msg=f"{adr}: {then} — mid-wait observer must see report statuses",
        )

        current_status = mid_wait_statuses[-1]
        current_sub_stage = _login_sub_stage(current_status)
        self.assertIsNotNone(
            current_sub_stage,
            msg=(
                f"{adr}: {then} — current report/dashboard status during "
                f"pre-wall wait must be exactly one of: opening login, "
                f"waiting for login, harvesting session (not a static "
                f"opening line or other status; got current={current_status!r} "
                f"in mid-wait {mid_wait_statuses!r})"
            ),
        )
        self.assertIn(
            current_sub_stage,
            LOGIN_SUB_STAGES,
            msg=f"{adr}: {then} — got current={current_status!r}",
        )
        self.assertFalse(
            _is_static_opening_only_status(current_status),
            msg=(
                f"{adr}: {then} — current status must not be a single static "
                f"opening line for the wait (got {current_status!r})"
            ),
        )

        self.assertFalse(
            _is_fetch_sub_stage(current_status),
            msg=(
                f"{adr}: {then} — fetch sub-stage must not be current during "
                f"the pre-wall login wait (got {current_status!r})"
            ),
        )
        mid_fetch = [
            text for text in mid_wait_statuses if _is_fetch_sub_stage(text)
        ]
        self.assertEqual(
            mid_fetch,
            [],
            msg=(
                f"{adr}: {then} — fetch sub-stage must not appear during the "
                f"pre-wall login wait (got {mid_fetch!r} in "
                f"{mid_wait_statuses!r})"
            ),
        )

    def test_s4_failure_wait_ends_clear_login_failure_not_wait_status(
        self,
    ) -> None:
        """ADR-0016 S4 Failure that matters: Report/dashboard shows a clear
        failure status for this portal login, not an in-progress login wait
        status.
        """
        adr = "ADR-0016 S4 Failure that matters"
        then = THEN_S4_FAILURE
        auth = _FakeMembershipAuth(complete_login=False)

        stage_messages, stats = self._run_gui_sod_login_attempt(
            adr_label=adr, then=then, auth=auth
        )

        status_texts = _report_dashboard_status_texts(stage_messages)
        login_failures = [
            text for text in status_texts if _is_clear_login_failure_status(text)
        ]
        self.assertTrue(
            login_failures,
            msg=(
                f"{adr}: {then} — report/dashboard must show a clear failure "
                f"status for this portal login, not an in-progress login wait "
                f"(got statuses={status_texts!r}, error={stats.get('error')!r})"
            ),
        )
        login_related = [
            text
            for text in status_texts
            if _is_clear_login_failure_status(text)
            or _is_in_progress_login_wait_status(text)
            or _is_static_opening_only_status(text)
        ]
        self.assertTrue(login_related, msg=f"{adr}: {then}")
        final_login_status = login_related[-1]
        self.assertTrue(
            _is_clear_login_failure_status(final_login_status),
            msg=(
                f"{adr}: {then} — final report/dashboard status must be a "
                f"clear portal-login failure, not an in-progress wait "
                f"(got {final_login_status!r})"
            ),
        )
        self.assertFalse(
            _is_in_progress_login_wait_status(final_login_status),
            msg=(
                f"{adr}: {then} — must not remain an in-progress login wait "
                f"status (got {final_login_status!r})"
            ),
        )

    # --- S5 -----------------------------------------------------------------

    def test_s5_success_prereqs_ready_opens_membership_login_no_missing_tools_skip(
        self,
    ) -> None:
        """ADR-0016 S5 Success: Spejder does not emit the missing-tools
        warning and does not skip this portal for missing tools; it opens
        controlled-browser membership login (S3 path).
        """
        adr = "ADR-0016 S5 Success"
        then = THEN_S5_SUCCESS
        _require_sod_browser_tools_ready(adr_label=adr, then=then)
        auth = _FakeMembershipAuth(complete_login=False)
        board = _FakeSodBoard(listings=[_listing_entry()])
        status_messages: list[str] = []

        stats = self._run_sod_sync(
            adr_label=adr,
            then=then,
            enabled=True,
            session=None,
            session_rejected=True,
            auth=auth,
            board=board,
            browser_tools_ready=True,
            on_status_message=status_messages.append,
        )

        missing_tool_warnings = [
            text
            for text in status_messages
            if _is_missing_browser_tools_warning(text)
        ]
        self.assertEqual(
            missing_tool_warnings,
            [],
            msg=(
                f"{adr}: {then} — must not emit the missing-tools warning "
                f"when extended prerequisites are ready "
                f"(got statuses={status_messages!r})"
            ),
        )
        self.assertFalse(
            bool(stats.get("skipped_disabled")),
            msg=f"{adr}: {then}",
        )
        self.assertFalse(
            bool(
                stats.get("skipped_missing_tools")
                or stats.get("skipped_missing_browser_tools")
                or stats.get("skipped_sod_browser_tools")
            ),
            msg=(
                f"{adr}: {then} — must not skip this portal for missing "
                "tools when prerequisites are ready"
            ),
        )
        self.assertGreaterEqual(
            len(auth.open_calls),
            1,
            msg=(
                f"{adr}: {then} — must open controlled-browser membership "
                "login (S3 path) when prerequisites are ready and the wall "
                "is not yet cleared"
            ),
        )

    def test_s5_failure_missing_prereqs_warns_skips_no_login_rest_continues(
        self,
    ) -> None:
        """ADR-0016 S5 Failure that matters: Warning visible in the
        report/dashboard that optional controlled-browser tools are missing
        and the operator can install them or turn the State of Denmark
        checkbox off; this portal is skipped for this run only; the login
        window is not opened; the rest of sync continues.
        """
        adr = "ADR-0016 S5 Failure that matters"
        then = THEN_S5_FAILURE
        _require_sod_browser_tools_ready(adr_label=adr, then=then)
        auth = _FakeMembershipAuth(complete_login=True)
        board = _FakeSodBoard(listings=[_listing_entry()])
        before = _count_jobs(self.db_path)
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        stage_messages: list[tuple[str, str]] = []
        captured: dict[str, Any] = {}
        sod_returned = {"done": False}

        def _drive_gui_sod(*_a: Any, **kwargs: Any) -> dict[str, object]:
            if not bool(kwargs.get("enabled", True)):
                return {**_ITDAY_IDLE, "skipped_disabled": True}
            call_kw: dict[str, Any] = {
                "enabled": True,
                "session": None,
                "session_rejected": True,
                "membership_auth": auth,
                "fetch_listings": board.fetch_listings,
                "enrich_detail": board.enrich_detail,
                "unattended": bool(kwargs.get("unattended", False)),
            }
            for key in ("on_status_message", "on_status"):
                if key in kwargs:
                    call_kw[key] = kwargs[key]
            with _sod_browser_tools_ready_override(False):
                result = sync_fn(self.db_path, **call_kw)
            sod_returned["done"] = True
            captured["stats"] = result
            return result

        context = replace(
            self._gui_context(sod_enabled=True, adr_label=adr, then=then),
            on_stage=lambda sid, msg: stage_messages.append((sid, msg)),
        )
        with patch(
            "spejder.workflows.gui_sync.sync_itday_portal",
            return_value=dict(_ITDAY_IDLE),
        ), patch(
            "spejder.workflows.gui_sync.get_jobs_for_description_triage",
            return_value=[],
        ), patch(
            "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
            side_effect=_drive_gui_sod,
        ):
            sync_result = run_inbox_sync(context)

        stats = dict(captured.get("stats") or {})
        status_texts = _report_dashboard_status_texts(stage_messages)
        warnings = [
            text for text in status_texts if _is_missing_browser_tools_warning(text)
        ]
        self.assertTrue(
            warnings,
            msg=(
                f"{adr}: {then} — report/dashboard must show a warning that "
                "optional controlled-browser tools are missing; setup must "
                "start with activating the project virtual environment "
                "(e.g. source .venv/bin/activate) before "
                "pip install playwright && playwright install chromium "
                "(and/or turn the State of Denmark checkbox off) "
                f"(got statuses={status_texts!r})"
            ),
        )
        self.assertEqual(
            auth.open_calls,
            [],
            msg=(
                f"{adr}: {then} — the login window must not be opened when "
                "extended prerequisites are missing"
            ),
        )
        self.assertEqual(
            board.fetch_calls,
            [],
            msg=f"{adr}: {then} — this portal is skipped for this run only",
        )
        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0),
            0,
            msg=f"{adr}: {then}",
        )
        self.assertEqual(
            _count_jobs(self.db_path),
            before,
            msg=f"{adr}: {then}",
        )
        self.assertFalse(
            bool(stats.get("skipped_disabled")),
            msg=(
                f"{adr}: {then} — checkbox is on; skip is for missing tools, "
                "not skipped_disabled"
            ),
        )
        # Post-SoD only (IT-DAY runs before SoD and cannot prove this Then):
        # empty-inbox GUI completes past SoD with status/stage "skipped".
        self.assertTrue(
            sod_returned["done"]
            and getattr(sync_result, "status", None) == "skipped"
            and any(stage_id == "skipped" for stage_id, _msg in stage_messages),
            msg=(
                f"{adr}: {then} — the rest of sync continues after the SoD "
                "missing-tools path (empty-inbox run must complete past SoD; "
                "a hard-stop after SoD must fail). "
                f"sod_returned={sod_returned['done']!r}, "
                f"sync_status={getattr(sync_result, 'status', None)!r}, "
                f"stages={stage_messages!r}"
            ),
        )

    def test_s5_failure_chrome_without_playwright_no_login_s5_warning_on_report(
        self,
    ) -> None:
        """ADR-0016 S5 Failure that matters: Chrome present / Playwright
        absent must not open login; report/dashboard shows the S5
        missing-tools warning with workspace venv cue — not the old
        RuntimeError string mentioning Chrome/Chromium; not terminal-only.
        """
        adr = "ADR-0016 S5 Failure that matters"
        then = THEN_S5_FAILURE
        _require_sod_browser_tools_ready(adr_label=adr, then=then)
        # Exercise the real gate (Chrome≠ready without Playwright). setUp
        # forces ready=True for S2–S4; stop that for this symptom.
        if self._prereq_ready_patcher is not None:
            self._prereq_ready_patcher.stop()
            self._prereq_ready_patcher = None

        auth = _FakeMembershipAuth(complete_login=True)
        board = _FakeSodBoard(listings=[_listing_entry()])
        before = _count_jobs(self.db_path)
        sync_fn = _require_sod_sync(adr_label=adr, then=then)
        stage_messages: list[tuple[str, str]] = []
        captured: dict[str, Any] = {}
        sod_returned = {"done": False}

        def _drive_gui_sod(*_a: Any, **kwargs: Any) -> dict[str, object]:
            if not bool(kwargs.get("enabled", True)):
                return {**_ITDAY_IDLE, "skipped_disabled": True}
            call_kw: dict[str, Any] = {
                "enabled": True,
                "session": None,
                "session_rejected": True,
                "membership_auth": auth,
                "fetch_listings": board.fetch_listings,
                "enrich_detail": board.enrich_detail,
                "unattended": bool(kwargs.get("unattended", False)),
            }
            for key in ("on_status_message", "on_status"):
                if key in kwargs:
                    call_kw[key] = kwargs[key]
            # Real controlled_browser_tools_ready under Chrome-without-Playwright.
            with _hermetic_chrome_without_playwright():
                result = sync_fn(self.db_path, **call_kw)
            sod_returned["done"] = True
            captured["stats"] = result
            return result

        context = replace(
            self._gui_context(sod_enabled=True, adr_label=adr, then=then),
            on_stage=lambda sid, msg: stage_messages.append((sid, msg)),
        )
        with patch(
            "spejder.workflows.gui_sync.sync_itday_portal",
            return_value=dict(_ITDAY_IDLE),
        ), patch(
            "spejder.workflows.gui_sync.get_jobs_for_description_triage",
            return_value=[],
        ), patch(
            "spejder.workflows.gui_sync.sync_state_of_denmark_portal",
            side_effect=_drive_gui_sod,
        ):
            sync_result = run_inbox_sync(context)

        stats = dict(captured.get("stats") or {})
        status_texts = _report_dashboard_status_texts(stage_messages)
        warnings = [
            text for text in status_texts if _is_missing_browser_tools_warning(text)
        ]
        old_runtime_on_report = [
            text
            for text in status_texts
            if _OLD_CHROME_FALLBACK_RUNTIMEERROR_RE.search(str(text or ""))
        ]

        self.assertEqual(
            auth.open_calls,
            [],
            msg=(
                f"{adr}: {then} — without Playwright (even when system Chrome "
                "exists), sync must not call open_browser_login / must not "
                "open a login window "
                f"(open_calls={auth.open_calls!r})"
            ),
        )
        self.assertTrue(
            warnings,
            msg=(
                f"{adr}: {then} — report/dashboard (on_status_message / report "
                "surface) must show the S5 missing-tools warning with "
                "source .venv/bin/activate then "
                "pip install playwright && playwright install chromium "
                "(or turn the State of Denmark checkbox off); not "
                "terminal-only "
                f"(got statuses={status_texts!r})"
            ),
        )
        self.assertEqual(
            old_runtime_on_report,
            [],
            msg=(
                f"{adr}: {then} — report warning must be the S5 missing-tools "
                "text with venv cue, not the old RuntimeError "
                "'install Playwright … or Chrome/Chromium' "
                f"(got old_runtime_on_report={old_runtime_on_report!r}, "
                f"statuses={status_texts!r})"
            ),
        )
        self.assertTrue(
            bool(
                stats.get("skipped_missing_tools")
                or stats.get("skipped_missing_browser_tools")
                or stats.get("skipped_sod_browser_tools")
            ),
            msg=(
                f"{adr}: {then} — this portal is skipped for this run only "
                f"(missing tools; got stats={stats!r})"
            ),
        )
        self.assertFalse(
            bool(stats.get("skipped_disabled")),
            msg=(
                f"{adr}: {then} — checkbox is on; skip is for missing tools, "
                "not skipped_disabled"
            ),
        )
        self.assertEqual(
            board.fetch_calls,
            [],
            msg=f"{adr}: {then} — this portal is skipped for this run only",
        )
        self.assertEqual(
            int(stats.get("inserted_new", 0) or 0),
            0,
            msg=f"{adr}: {then}",
        )
        self.assertEqual(
            _count_jobs(self.db_path),
            before,
            msg=f"{adr}: {then}",
        )
        self.assertTrue(
            sod_returned["done"]
            and getattr(sync_result, "status", None) == "skipped"
            and any(stage_id == "skipped" for stage_id, _msg in stage_messages),
            msg=(
                f"{adr}: {then} — the rest of sync continues after the SoD "
                "Chrome-without-Playwright missing-tools path. "
                f"sod_returned={sod_returned['done']!r}, "
                f"sync_status={getattr(sync_result, 'status', None)!r}, "
                f"stages={stage_messages!r}"
            ),
        )


if __name__ == "__main__":
    unittest.main()
