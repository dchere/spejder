"""State of Denmark membership careers board — fetch, enrich, browser session.

Production defaults for portal sync injectables. Session file is workspace-
resolved ``state_of_denmark_session.json``; login wait defaults to 15 minutes.
Password paste is not the primary auth path — Spejder opens a controlled
browser, waits for membership login, harvests cookies, then persists them.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import json
import os
import shutil
import socket
import struct
import subprocess
import time
import urllib.error
import urllib.request
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urljoin, urlparse
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup

from spejder.core import resolve_user_path

SOD_PORTAL_SOURCE = "State of Denmark"
SOD_PORTAL_BASE = "https://careers.state-of-denmark.com"
# Operator-confirmed job-search path (product default listing fetch).
SOD_JOBS_SEARCH_PATH = "/job-search"
SOD_MEMBERSHIP_LOGIN_PATH = "/_hcms/mem/login"
# Login redirect_url is the bare path — not an absolute widest-fetch URL.
SOD_LOGIN_REDIRECT_PATH = "/job-search"
SOD_SESSION_FILENAME = "state_of_denmark_session.json"
# Durable Chromium user-data for membership login (workspace-resolved; not temp).
SOD_BROWSER_PROFILE_DIRNAME = "state_of_denmark_browser_profile"
# Plan default: operator login wait bound (15 minutes).
SOD_LOGIN_WAIT_SECONDS = 15 * 60
_DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
_POLL_INTERVAL_SEC = 2.0
_LOGIN_MARKERS = (
    "sign in",
    "log in",
    "hubspot",
    "authentication",
    "member login",
)
_ENV_LOGIN_WAIT = "SPEJDER_SOD_LOGIN_WAIT_SECONDS"


def browser_profile_dir() -> str:
    """Workspace-resolved durable Chromium profile for membership login."""
    return resolve_user_path(SOD_BROWSER_PROFILE_DIRNAME)


class MembershipSessionRejected(RuntimeError):
    """Session missing auth or board returned a login wall / 401 / 403."""


def session_file_path() -> str:
    return resolve_user_path(SOD_SESSION_FILENAME)


def load_persisted_session() -> Any:
    path = session_file_path()
    if not os.path.isfile(path):
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            payload = json.load(handle)
    except (OSError, json.JSONDecodeError, TypeError, ValueError):
        return None
    if not _session_is_usable(payload):
        return None
    return payload


def clear_persisted_session() -> None:
    path = session_file_path()
    try:
        if os.path.isfile(path):
            os.remove(path)
    except OSError:
        pass


def _session_is_usable(session: Any) -> bool:
    if session is None:
        return False
    if isinstance(session, str):
        return bool(session.strip())
    if isinstance(session, dict):
        cookies = session.get("cookies")
        if isinstance(cookies, str) and cookies.strip():
            return True
        if isinstance(cookies, dict) and any(str(v).strip() for v in cookies.values()):
            return True
        if isinstance(cookies, list) and cookies:
            return True
        token = session.get("token") or session.get("session")
        return bool(isinstance(token, str) and token.strip())
    return False


def _cookie_header(session: Any) -> str:
    if session is None:
        return ""
    if isinstance(session, str):
        return session.strip()
    if isinstance(session, dict):
        cookies = session.get("cookies")
        if isinstance(cookies, str):
            return cookies.strip()
        if isinstance(cookies, dict):
            return "; ".join(f"{k}={v}" for k, v in cookies.items() if v is not None)
        if isinstance(cookies, list):
            parts: list[str] = []
            for item in cookies:
                if isinstance(item, dict) and item.get("name"):
                    parts.append(f"{item['name']}={item.get('value', '')}")
            return "; ".join(parts)
        token = session.get("token") or session.get("session")
        if isinstance(token, str) and token.strip():
            return token.strip()
    return ""


def _request_headers(session: Any) -> dict[str, str]:
    headers = {
        "User-Agent": _DEFAULT_USER_AGENT,
        "Accept": "text/html,application/xhtml+xml",
    }
    cookie = _cookie_header(session)
    if cookie:
        headers["Cookie"] = cookie
    return headers


def _html_is_login_wall(html_text: str) -> bool:
    low = (html_text or "").lower()
    if not low.strip():
        return False
    hits = sum(1 for marker in _LOGIN_MARKERS if marker in low)
    has_password = 'type="password"' in low or "type='password'" in low
    return has_password and hits >= 1


def _fetch_html(url: str, *, session: Any, timeout_sec: int = 20) -> str:
    req = Request(url, headers=_request_headers(session))
    try:
        with urlopen(req, timeout=timeout_sec) as response:
            charset = response.headers.get_content_charset() or "utf-8"
            html_text = response.read().decode(charset, errors="replace")
    except HTTPError as exc:
        if int(getattr(exc, "code", 0) or 0) in (401, 403):
            raise MembershipSessionRejected(
                f"State of Denmark session rejected ({exc.code}) for {url}"
            ) from exc
        raise RuntimeError(f"State of Denmark fetch failed for {url}: {exc}") from exc
    except (URLError, TimeoutError, OSError) as exc:
        raise RuntimeError(f"State of Denmark fetch failed for {url}: {exc}") from exc
    if _html_is_login_wall(html_text):
        raise MembershipSessionRejected(
            f"State of Denmark login wall for {url}"
        )
    return html_text


def _search_url(filters: dict[str, Any] | None) -> str:
    raw = dict(filters or {})
    params = {
        "search": str(raw.get("search", "")),
        "sector": str(raw.get("sector", "all") or "all"),
        "jobtype": str(raw.get("jobtype", "")),
        "region": str(raw.get("region", "")),
        "jobtitles": str(raw.get("jobtitles", "all") or "all"),
    }
    return f"{SOD_PORTAL_BASE}{SOD_JOBS_SEARCH_PATH}?{urlencode(params)}"


def _membership_login_url() -> str:
    """HubSpot membership gate with redirect_url=/job-search (operator exact)."""
    # Do not urlencode the path — operator pin is literal redirect_url=/job-search.
    # Do not build redirect from old /jobs/search or absolute widest fetch URL.
    return (
        f"{SOD_PORTAL_BASE}{SOD_MEMBERSHIP_LOGIN_PATH}"
        f"?redirect_url={SOD_LOGIN_REDIRECT_PATH}"
    )


# Default login open: HubSpot /_hcms/mem/login?redirect_url=/job-search.
SOD_LOGIN_URL = _membership_login_url()


def _url_is_membership_login(url: str) -> bool:
    """True while the browser is still on the HubSpot membership login gate.

    Wall is ``/_hcms/mem/login`` — not a bare ``"/login" not in url`` check
    (that false-stuck on the membership path). Cleared when the operator
    lands on job-search (bare or with widest filters).
    """
    return SOD_MEMBERSHIP_LOGIN_PATH in (url or "").lower()


def _parse_listing_cards(html_text: str) -> list[dict]:
    soup = BeautifulSoup(html_text or "", "html.parser")
    entries: list[dict] = []
    seen: set[str] = set()
    for anchor in soup.select("a[href]"):
        href_raw = anchor.get("href")
        href = str(href_raw or "").strip()
        if not href:
            continue
        link = urljoin(SOD_PORTAL_BASE, href).split("#", 1)[0]
        if "/jobs/" not in link.lower():
            continue
        if "jobs/search" in link.lower():
            continue
        if link in seen:
            continue
        seen.add(link)
        title = anchor.get_text(" ", strip=True) or "Untitled"
        card = anchor.find_parent(["article", "li", "div"]) or anchor
        card_text = " ".join(card.get_text(" ", strip=True).split())
        entries.append(
            {
                "position_link": link,
                "company": "",
                "title": title,
                "place": "",
                "raw_text": card_text or title,
                "source": SOD_PORTAL_SOURCE,
                "detail_url": link,
            }
        )
    return entries


def _chrome_candidates() -> list[str]:
    env = (os.environ.get("SPEJDER_SOD_CHROME_PATH") or "").strip()
    names = [
        env,
        "google-chrome",
        "google-chrome-stable",
        "chromium",
        "chromium-browser",
        "chrome",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
    ]
    found: list[str] = []
    for name in names:
        if not name:
            continue
        if os.path.isfile(name) and os.access(name, os.X_OK):
            found.append(name)
            continue
        resolved = shutil.which(name)
        if resolved:
            found.append(resolved)
    # Preserve order, drop dupes.
    out: list[str] = []
    seen: set[str] = set()
    for path in found:
        if path not in seen:
            seen.add(path)
            out.append(path)
    return out


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _ws_recv_frame(sock: socket.socket) -> tuple[int, bytes]:
    header = sock.recv(2)
    if len(header) < 2:
        raise OSError("short websocket header")
    opcode = header[0] & 0x0F
    length = header[1] & 0x7F
    if length == 126:
        ext = sock.recv(2)
        length = struct.unpack("!H", ext)[0]
    elif length == 127:
        ext = sock.recv(8)
        length = struct.unpack("!Q", ext)[0]
    data = b""
    while len(data) < length:
        chunk = sock.recv(length - len(data))
        if not chunk:
            break
        data += chunk
    return opcode, data


def _ws_send_text(sock: socket.socket, text: str) -> None:
    payload = text.encode("utf-8")
    header = bytearray([0x81])
    n = len(payload)
    mask_bit = 0x80
    if n < 126:
        header.append(mask_bit | n)
    elif n < 65536:
        header.append(mask_bit | 126)
        header.extend(struct.pack("!H", n))
    else:
        header.append(mask_bit | 127)
        header.extend(struct.pack("!Q", n))
    mask = os.urandom(4)
    header.extend(mask)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    sock.sendall(header + masked)


def _cdp_call(ws_url: str, method: str, params: dict | None = None) -> Any:
    parsed = urlparse(ws_url)
    host = parsed.hostname or "127.0.0.1"
    port = int(parsed.port or 80)
    path = parsed.path or "/"
    if parsed.query:
        path = f"{path}?{parsed.query}"
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    req = (
        f"GET {path} HTTP/1.1\r\n"
        f"Host: {host}:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n"
    ).encode("ascii")
    sock = socket.create_connection((host, port), timeout=10)
    try:
        sock.sendall(req)
        # Read HTTP upgrade response headers.
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                break
            buf += chunk
        expect = base64.b64encode(
            hashlib.sha1(
                (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")
            ).digest()
        ).decode("ascii")
        if expect not in buf.decode("latin1", errors="ignore"):
            raise OSError("websocket upgrade failed")
        msg_id = 1
        body = {"id": msg_id, "method": method}
        if params:
            body["params"] = params
        _ws_send_text(sock, json.dumps(body))
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            opcode, data = _ws_recv_frame(sock)
            if opcode == 0x1:
                payload = json.loads(data.decode("utf-8"))
                if payload.get("id") == msg_id:
                    if "error" in payload:
                        raise OSError(str(payload["error"]))
                    return payload.get("result")
            elif opcode == 0x8:
                break
        raise OSError(f"no CDP result for {method}")
    finally:
        with contextlib.suppress(OSError):
            sock.close()


# HubSpot membership login may set cookies on board host and auth hosts.
_AUTH_COOKIE_DOMAIN_SUFFIXES = (
    "careers.state-of-denmark.com",
    "state-of-denmark.com",
    "hubspot.com",
    "hs-sites.com",
)


def _cookies_for_board(cookies: list[dict[str, Any]]) -> dict[str, str]:
    out: dict[str, str] = {}
    for cookie in cookies:
        domain = str(cookie.get("domain") or "").lstrip(".").lower()
        name = str(cookie.get("name") or "")
        if not name:
            continue
        if not domain or any(
            domain == suffix or domain.endswith("." + suffix)
            for suffix in _AUTH_COOKIE_DOMAIN_SUFFIXES
        ):
            out[name] = str(cookie.get("value") or "")
    return out


def _session_from_cookie_map(cookies: dict[str, str]) -> dict[str, Any] | None:
    cleaned = {k: v for k, v in cookies.items() if k and str(v).strip()}
    if not cleaned:
        return None
    return {"cookies": cleaned}


class StateOfDenmarkMembershipAuth:
    """Controlled browser login, cookie harvest, persist locally.

    Product open always uses a durable non-anonymous Chromium profile
    (workspace ``state_of_denmark_browser_profile``), not a throwaway temp dir.
    ``persistent_profile`` / ``anonymous`` are markers for defaults and hermetic
    asserts; they do not switch open onto an anonymous throwaway profile.
    """

    def __init__(
        self,
        *,
        login_url: str = SOD_LOGIN_URL,
        wait_seconds: float = SOD_LOGIN_WAIT_SECONDS,
        session_path: str | None = None,
        poll_interval_sec: float = _POLL_INTERVAL_SEC,
        user_data_dir: str | None = None,
        persistent_profile: bool = True,
        anonymous: bool = False,
    ) -> None:
        self.login_url = login_url
        self.wait_seconds = float(wait_seconds)
        self._session_path = session_path
        self.poll_interval_sec = float(poll_interval_sec)
        # Markers for product defaults / hermetic asserts (ADR-0016 S3). Open
        # always uses the durable profile dir below — not a throwaway path.
        self.persistent_profile = bool(persistent_profile)
        self.anonymous = bool(anonymous)
        profile_dir = str(user_data_dir or browser_profile_dir()).strip()
        self.user_data_dir = profile_dir
        self.browser_profile_dir = profile_dir
        self._chrome_proc: subprocess.Popen[bytes] | None = None
        self._chrome_port: int | None = None
        self._chrome_user_data: str | None = None
        self._playwright: Any = None
        self._pw_browser: Any = None
        self._pw_context: Any = None
        self._pw_page: Any = None

    def _path(self) -> str:
        return self._session_path or session_file_path()

    def _apply_open_profile_kwargs(self, kwargs: dict[str, Any]) -> None:
        """Honor open_browser_login profile kwargs without losing durable defaults."""
        if "persistent_profile" in kwargs:
            self.persistent_profile = bool(kwargs["persistent_profile"])
        if "anonymous" in kwargs:
            self.anonymous = bool(kwargs["anonymous"])
        for attr in (
            "user_data_dir",
            "browser_profile_dir",
            "persistent_user_data_dir",
            "profile_dir",
            "persistent_profile_dir",
        ):
            raw = kwargs.get(attr)
            if raw is None or not str(raw).strip():
                continue
            profile_dir = str(raw).strip()
            self.user_data_dir = profile_dir
            self.browser_profile_dir = profile_dir
            break

    def _stop_browser(self) -> None:
        # Persistent context: close context (no separate browser handle).
        if self._pw_context is not None:
            with contextlib.suppress(Exception):
                self._pw_context.close()
            self._pw_context = None
            self._pw_page = None
        if self._pw_browser is not None:
            with contextlib.suppress(Exception):
                self._pw_browser.close()
            self._pw_browser = None
        if self._playwright is not None:
            with contextlib.suppress(Exception):
                self._playwright.stop()
            self._playwright = None
        if self._chrome_proc is not None:
            try:
                self._chrome_proc.terminate()
                self._chrome_proc.wait(timeout=5)
            except Exception:
                with contextlib.suppress(Exception):
                    self._chrome_proc.kill()
            self._chrome_proc = None
        # Never rmtree the durable profile — login must stick across waits.
        self._chrome_user_data = None
        self._chrome_port = None

    def _open_playwright(self) -> bool:
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            return False
        profile_dir = self.user_data_dir
        os.makedirs(profile_dir, exist_ok=True)
        self._playwright = sync_playwright().start()
        # Always durable product path (not launch + new_context anonymous).
        self._pw_context = self._playwright.chromium.launch_persistent_context(
            profile_dir,
            headless=False,
        )
        self._pw_browser = None
        pages = list(self._pw_context.pages or [])
        self._pw_page = pages[0] if pages else self._pw_context.new_page()
        self._pw_page.goto(self.login_url, wait_until="domcontentloaded")
        return True

    def _open_chrome_cdp(self) -> bool:
        candidates = _chrome_candidates()
        if not candidates:
            return False
        port = _free_port()
        user_data = self.user_data_dir
        os.makedirs(user_data, exist_ok=True)
        cmd = [
            candidates[0],
            f"--remote-debugging-port={port}",
            f"--user-data-dir={user_data}",
            "--no-first-run",
            "--no-default-browser-check",
            self.login_url,
        ]
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
        except OSError:
            return False
        self._chrome_proc = proc
        self._chrome_port = port
        self._chrome_user_data = user_data
        # Wait briefly for DevTools HTTP endpoint.
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/json/version", timeout=1
                ) as resp:
                    if resp.status == 200:
                        return True
            except Exception:
                time.sleep(0.2)
        self._stop_browser()
        return False

    def open_browser_login(self, **kwargs: Any) -> None:
        self._apply_open_profile_kwargs(kwargs)
        self._stop_browser()
        print(
            "State of Denmark: opening controlled browser login "
            f"(wait up to {int(self.wait_seconds)}s; Spejder harvests cookies)"
        )
        # Zero wait: open+wait still run (never quiet skip) but do not launch
        # a browser or raise for missing Chrome.
        if self.wait_seconds <= 0:
            return
        if self._open_playwright():
            return
        if self._open_chrome_cdp():
            return
        raise RuntimeError(
            "State of Denmark login needs a controlled browser: install Playwright "
            "(`pip install playwright && playwright install chromium`) or Chrome/Chromium"
        )

    @staticmethod
    def _harvest_permission_failure(cause: BaseException | None = None) -> RuntimeError:
        """Raise-ready error when the browser looks logged in but harvest is blocked."""
        # Same product language as hermetic S3/S4 harvest/permission failure.
        err = RuntimeError(
            "State of Denmark: harvest/permission failure "
            "(browser looks logged in; OS blocked session harvest)"
        )
        if cause is not None:
            err.__cause__ = cause
        return err

    def _harvest_playwright(self) -> dict[str, Any] | None:
        """Read Playwright cookies. Propagates OS/API failures (do not swallow)."""
        if self._pw_context is None:
            return None
        cookies = self._pw_context.cookies()
        mapped = {
            str(c.get("name") or ""): str(c.get("value") or "")
            for c in cookies
            if c.get("name")
        }
        # Prefer board-host cookies when present.
        board = _cookies_for_board(
            [
                {
                    "name": k,
                    "value": v,
                    "domain": urlparse(SOD_PORTAL_BASE).hostname or "",
                }
                for k, v in mapped.items()
            ]
        )
        return _session_from_cookie_map(board or mapped)

    def _chrome_cdp_page_url(self) -> str:
        """Best-effort current page URL from Chrome DevTools ``/json/list``."""
        if self._chrome_port is None:
            return ""
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{self._chrome_port}/json/list", timeout=2
            ) as resp:
                pages = json.loads(resp.read().decode("utf-8"))
            if not isinstance(pages, list):
                return ""
            board_host = (urlparse(SOD_PORTAL_BASE).hostname or "").lower()
            fallback = ""
            for page in pages:
                if not isinstance(page, dict):
                    continue
                url = str(page.get("url") or "")
                if not url.startswith("http"):
                    continue
                if not fallback:
                    fallback = url
                if board_host and board_host in url.lower():
                    return url
            return fallback
        except Exception:
            return ""

    def _harvest_chrome_cdp(self) -> dict[str, Any] | None:
        """Read Chrome cookies via CDP. Propagates DevTools/OS failures."""
        if self._chrome_port is None:
            return None
        with urllib.request.urlopen(
            f"http://127.0.0.1:{self._chrome_port}/json/version", timeout=2
        ) as resp:
            version = json.loads(resp.read().decode("utf-8"))
        ws_url = str(version.get("webSocketDebuggerUrl") or "")
        if not ws_url:
            raise OSError("Chrome DevTools websocket URL missing (harvest unreachable)")
        result = _cdp_call(ws_url, "Network.getAllCookies")
        cookies = list((result or {}).get("cookies") or [])
        board = _cookies_for_board(cookies)
        if board:
            return _session_from_cookie_map(board)
        # Fall back to all named cookies if domain filter matched none.
        mapped = {
            str(c.get("name") or ""): str(c.get("value") or "")
            for c in cookies
            if c.get("name")
        }
        return _session_from_cookie_map(mapped)

    def _playwright_page_url(self) -> str:
        try:
            return str(self._pw_page.url if self._pw_page is not None else "")
        except Exception:
            return ""

    def wait_for_usable_session(self, **kwargs: Any) -> Any:
        """Poll until usable session, wait ends, or harvest/permission failure.

        When the page has left the membership login wall but cookie harvest is
        unreachable or denied (OS/CDP/Playwright), raise immediately — do not
        look like a healthy wait until the ceiling.
        """
        del kwargs
        deadline = time.monotonic() + max(0.0, self.wait_seconds)
        while time.monotonic() <= deadline:
            if self._pw_context is not None:
                url = self._playwright_page_url()
                left_wall = bool(url) and not _url_is_membership_login(url)
                try:
                    session = self._harvest_playwright()
                except Exception as exc:
                    if left_wall:
                        raise self._harvest_permission_failure(exc) from exc
                    session = None
                if _session_is_usable(session) and left_wall:
                    return session
            elif self._chrome_port is not None:
                url = self._chrome_cdp_page_url()
                left_wall = bool(url) and not _url_is_membership_login(url)
                try:
                    session = self._harvest_chrome_cdp()
                except Exception as exc:
                    if left_wall:
                        raise self._harvest_permission_failure(exc) from exc
                    session = None
                if _session_is_usable(session) and left_wall:
                    return session
            if self.poll_interval_sec > 0:
                time.sleep(self.poll_interval_sec)
            else:
                break
        return None

    def persist_session(self, session: Any, **kwargs: Any) -> None:
        del kwargs
        path = self._path()
        parent = os.path.dirname(os.path.abspath(path))
        if parent:
            os.makedirs(parent, exist_ok=True)
        payload = session if isinstance(session, (dict, list)) else {"cookies": str(session)}
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, sort_keys=True)
            handle.write("\n")
        with contextlib.suppress(OSError):
            os.chmod(path, 0o600)
        self._stop_browser()

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self._stop_browser()


def fetch_listings(
    *,
    session: Any,
    filters: Any = None,
    **kwargs: Any,
) -> list[dict]:
    del kwargs
    html_text = _fetch_html(
        _search_url(filters if isinstance(filters, dict) else None),
        session=session,
    )
    return _parse_listing_cards(html_text)


def enrich_detail(
    entry: dict[str, Any],
    *,
    session: Any,
    **kwargs: Any,
) -> dict:
    del kwargs
    merged = dict(entry)
    detail_url = str(
        merged.get("detail_url") or merged.get("position_link") or ""
    ).strip()
    if not detail_url.startswith(("http://", "https://")):
        return merged
    html_text = _fetch_html(detail_url, session=session)
    soup = BeautifulSoup(html_text or "", "html.parser")
    for node in soup(["script", "style", "noscript"]):
        node.decompose()
    page_text = " ".join(soup.get_text(" ", strip=True).split())
    if page_text:
        merged["raw_text"] = page_text
    return merged


def default_membership_auth() -> StateOfDenmarkMembershipAuth:
    return StateOfDenmarkMembershipAuth()


def runtime_membership_auth() -> StateOfDenmarkMembershipAuth:
    """Production auth factory for GUI/CLI callers.

    Uses ``SOD_LOGIN_WAIT_SECONDS`` (15 minutes) by default. Override with
    ``SPEJDER_SOD_LOGIN_WAIT_SECONDS`` (including intentional ``0``). When wait
    is positive, poll stays positive; when wait is ``0``, poll is ``0``.
    """
    wait = float(SOD_LOGIN_WAIT_SECONDS)
    env_raw = os.environ.get(_ENV_LOGIN_WAIT, "").strip()
    if env_raw:
        wait = float(env_raw)
    poll = 0.0 if wait <= 0 else _POLL_INTERVAL_SEC
    return StateOfDenmarkMembershipAuth(
        wait_seconds=wait,
        poll_interval_sec=poll,
    )
