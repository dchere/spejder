"""Persistence, chrome, and last-generated dates for ADR-0003 / ADR-0006 / ADR-0008 bootstrap blocks."""

from __future__ import annotations

import contextlib
import json
import os
import re
import tempfile
import threading
from datetime import date
from typing import Any

from spejder.config import AppConfig
from spejder.workflows.user_portrait import (
    load_portrait,
    portrait_file_path,
    save_portrait,
)

UPDATE_HINT = "Generate once first."
DISCARD_CONFIRM = "Discard unsaved changes on this block?"
_META_FILENAME = "bootstrap_blocks_meta.json"
_REFLECTION_REPORT_FILENAME = "reflection_report.txt"
_META_COVER_FILENAME = "meta_cover.txt"

_block_locks: dict[str, threading.Lock] = {}
_block_locks_guard = threading.Lock()
# Pending technical report written on Reflection accept (not on Save-alone / decline).
_pending_reflection_reports: dict[str, str] = {}
# Pending pruned meta-cover letter written on Self-introduction accept (not Save-alone).
_pending_meta_covers: dict[str, str] = {}


class BlockBusyError(RuntimeError):
    """Raised when Update/Generate is already in progress for a block."""


def _blocks_dir(profile: AppConfig) -> str:
    path = portrait_file_path(profile)
    directory = os.path.dirname(os.path.abspath(path))
    return directory or os.getcwd()


def reflection_report_path(profile: AppConfig) -> str:
    """Sibling text artifact beside other generated block files (not in the database)."""
    return os.path.join(_blocks_dir(profile), _REFLECTION_REPORT_FILENAME)


def load_reflection_report(profile: AppConfig) -> str:
    path = reflection_report_path(profile)
    if not path or not os.path.isfile(path):
        return ""
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except OSError:
        return ""


def save_reflection_report(profile: AppConfig, text: str) -> None:
    path = reflection_report_path(profile)
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(
        dir=directory or None, prefix=".reflection-report-", suffix=".tmp"
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_path, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def set_pending_reflection_report(profile: AppConfig, text: str) -> None:
    """Stage a technical analysis report for the next successful Reflection accept."""
    _pending_reflection_reports[_blocks_dir(profile)] = text


def clear_pending_reflection_report(profile: AppConfig) -> None:
    _pending_reflection_reports.pop(_blocks_dir(profile), None)


def meta_cover_path(profile: AppConfig) -> str:
    """Sibling text artifact: pruned meta-cover letter (persisted on accept)."""
    return os.path.join(_blocks_dir(profile), _META_COVER_FILENAME)


def load_meta_cover(profile: AppConfig) -> str:
    """Read persisted meta-cover if present (optional later Update input; not wired yet)."""
    path = meta_cover_path(profile)
    if not path or not os.path.isfile(path):
        return ""
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except OSError:
        return ""


def save_meta_cover(profile: AppConfig, text: str) -> None:
    path = meta_cover_path(profile)
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory or None, prefix=".meta-cover-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_path, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def set_pending_meta_cover(profile: AppConfig, text: str) -> None:
    """Stage a pruned meta-cover letter for the next successful Self-introduction accept."""
    _pending_meta_covers[_blocks_dir(profile)] = text


def clear_pending_meta_cover(profile: AppConfig) -> None:
    _pending_meta_covers.pop(_blocks_dir(profile), None)


def _report_from_visible_reflection(text: str) -> str:
    """Minimal countable technical report derived from visible interest-area headings.

    ADR-0008: never invent a synthetic ``general`` bucket when headings are absent.
    Returns empty string when no real interest-area headings are present.
    """
    areas: list[str] = []
    for line in (text or "").splitlines():
        match = re.match(r"^\s{0,3}#{1,6}\s*(\S.+?)\s*$", line)
        if match:
            areas.append(match.group(1).strip())
    if not areas:
        return ""
    lines = ["TECHNICAL ANALYSIS REPORT"]
    for area in areas:
        key = area.split()[0].lower() if area else ""
        if not key:
            continue
        lines.append(f"interest_area {key} count=1")
    if len(lines) == 1:
        return ""
    return "\n".join(lines) + "\n"


def _block_path(block_id: str, profile: AppConfig) -> str:
    if block_id == "portrait":
        return portrait_file_path(profile)
    base = _blocks_dir(profile)
    if block_id == "reflection":
        return os.path.join(base, "reflection.txt")
    if block_id.startswith("voice:"):
        lang = block_id.split(":", 1)[1].strip().lower()
        return os.path.join(base, f"voice_{lang}.txt")
    raise ValueError(f"unknown block_id: {block_id}")


def _meta_path(profile: AppConfig) -> str:
    return os.path.join(_blocks_dir(profile), _META_FILENAME)


def _load_meta(profile: AppConfig) -> dict[str, str]:
    path = _meta_path(profile)
    if not os.path.isfile(path):
        return {}
    try:
        with open(path, encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return {}
    if not isinstance(data, dict):
        return {}
    return {str(k): str(v) for k, v in data.items() if v}


def _save_meta(profile: AppConfig, meta: dict[str, str]) -> None:
    path = _meta_path(profile)
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory or None, prefix=".bootstrap-meta-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(meta, handle, indent=2, sort_keys=True)
        os.replace(tmp_path, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def load_block_text(block_id: str, profile: AppConfig) -> str:
    path = _block_path(block_id, profile)
    if block_id == "portrait":
        return load_portrait(path)
    if not path or not os.path.isfile(path):
        return ""
    try:
        with open(path, encoding="utf-8") as handle:
            return handle.read()
    except OSError:
        return ""


def save_block_text(block_id: str, profile: AppConfig, text: str) -> None:
    path = _block_path(block_id, profile)
    if block_id == "portrait":
        save_portrait(path, text)
        return
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    fd, tmp_path = tempfile.mkstemp(dir=directory or None, prefix=".bootstrap-", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_path, path)
    except Exception:
        with contextlib.suppress(OSError):
            os.unlink(tmp_path)
        raise


def last_generated_day(block_id: str, profile: AppConfig) -> date | None:
    raw = _load_meta(profile).get(block_id)
    if not raw:
        return None
    try:
        return date.fromisoformat(raw[:10])
    except ValueError:
        return None


def set_last_generated_day(block_id: str, profile: AppConfig, day: date) -> None:
    meta = _load_meta(profile)
    meta[block_id] = day.isoformat()
    _save_meta(profile, meta)


def accept_block(block_id: str, profile: AppConfig, text: str) -> None:
    # Persist exactly what was accepted. Self-introduction shape (headings, scrub,
    # first-person conversion) runs only in prepare — not here — so committed text
    # equals the accepted string (ADR-0007 accept / remaining accept semantics).
    # No separate job-targeted cover-letter artifact is written on this path.
    if block_id == "reflection":
        key = _blocks_dir(profile)
        # Peek first: refused accept must leave pending staged for retry.
        pending = _pending_reflection_reports.get(key)
        report = pending if pending and pending.strip() else _report_from_visible_reflection(text)
        # ADR-0008: refuse accept that would invent a synthetic interest bucket
        # or bump date without a real technical report.
        if not (report or "").strip():
            raise ValueError(
                "Reflection accept requires a real technical report; no synthetic interest bucket"
            )
        if re.search(r"(?i)interest_area\s+general\b", report):
            raise ValueError("Reflection accept refused: synthetic interest bucket general")
        _pending_reflection_reports.pop(key, None)
        save_block_text(block_id, profile, text)
        set_last_generated_day(block_id, profile, date.today())
        save_reflection_report(profile, report)
        return
    if block_id == "portrait":
        key = _blocks_dir(profile)
        pending_cover = _pending_meta_covers.pop(key, None)
        save_block_text(block_id, profile, text)
        set_last_generated_day(block_id, profile, date.today())
        if pending_cover and pending_cover.strip():
            save_meta_cover(profile, pending_cover)
        return
    save_block_text(block_id, profile, text)
    set_last_generated_day(block_id, profile, date.today())


def chrome_state(
    block_id: str,
    profile: AppConfig,
    textarea: str = "",
    draft_pending: bool = False,
) -> dict[str, Any]:
    committed = load_block_text(block_id, profile)
    current = textarea if textarea is not None else committed
    has_day = last_generated_day(block_id, profile) is not None
    # Save: non-empty and differs from committed (Voice Generate-insufficient empty
    # vs committed stays disabled). Accept-ready draft_pending uses the same rule —
    # a pending draft that differs is already dirty; empty/sorry drafts are not.
    dirty = bool(current.strip()) and current != committed
    save_enabled = dirty
    return {
        "save_enabled": save_enabled,
        "discard_enabled": save_enabled,
        "draft_pending": bool(draft_pending),
        "copy_text": current,
        "update_enabled": has_day,
        "update_hint": UPDATE_HINT if not has_day else "",
        "generate_enabled": True,
        "visible": True,
        "editable": True,
    }


def discard_block(
    block_id: str,
    profile: AppConfig,
    *,
    confirm: bool,
    textarea: str = "",
    draft_pending: bool = False,
    soft_note: str = "",
    diff_html: str = "",
) -> dict[str, Any]:
    """Confirm-gated restore of committed textarea; never bumps last-generated (ADR-0009 S3)."""
    if not confirm:
        chrome = chrome_state(
            block_id,
            profile,
            textarea=textarea,
            draft_pending=draft_pending,
        )
        return {
            **chrome,
            "confirm_copy": DISCARD_CONFIRM,
            "textarea": textarea,
            "draft_pending": bool(draft_pending),
            "soft_note": soft_note,
            "diff_html": diff_html,
        }
    committed = load_block_text(block_id, profile)
    chrome = chrome_state(
        block_id,
        profile,
        textarea=committed,
        draft_pending=False,
    )
    return {
        **chrome,
        "confirm_copy": DISCARD_CONFIRM,
        "textarea": committed,
        "draft_pending": False,
        "soft_note": "",
        "diff_html": "",
    }


def lock_for(block_id: str) -> threading.Lock:
    with _block_locks_guard:
        lock = _block_locks.get(block_id)
        if lock is None:
            lock = threading.Lock()
            _block_locks[block_id] = lock
        return lock
