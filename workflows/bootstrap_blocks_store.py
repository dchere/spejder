"""Persistence, chrome, and last-generated dates for ADR-0003 bootstrap blocks."""

from __future__ import annotations

import contextlib
import json
import os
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
_META_FILENAME = "bootstrap_blocks_meta.json"

_block_locks: dict[str, threading.Lock] = {}
_block_locks_guard = threading.Lock()


class BlockBusyError(RuntimeError):
    """Raised when Update/Generate is already in progress for a block."""


def _blocks_dir(profile: AppConfig) -> str:
    path = portrait_file_path(profile)
    directory = os.path.dirname(os.path.abspath(path))
    return directory or os.getcwd()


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
    save_block_text(block_id, profile, text)
    set_last_generated_day(block_id, profile, date.today())


def chrome_state(
    block_id: str,
    profile: AppConfig,
    textarea: str = "",
) -> dict[str, Any]:
    committed = load_block_text(block_id, profile)
    current = textarea if textarea is not None else committed
    has_day = last_generated_day(block_id, profile) is not None
    dirty = bool(current.strip()) and current != committed
    return {
        "save_enabled": dirty,
        "copy_text": current,
        "update_enabled": has_day,
        "update_hint": UPDATE_HINT if not has_day else "",
        "generate_enabled": True,
        "visible": True,
        "editable": True,
    }


def lock_for(block_id: str) -> threading.Lock:
    with _block_locks_guard:
        lock = _block_locks.get(block_id)
        if lock is None:
            lock = threading.Lock()
            _block_locks[block_id] = lock
        return lock
