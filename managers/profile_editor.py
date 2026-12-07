"""Profile editor: field metadata and save/validate helpers for the dashboard UI."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from pydantic import ValidationError

from spejder.config import AppConfig
from spejder.core import resolve_user_path
from spejder.managers.profile_editor_fields import (
    GROUP_ORDER,
    GROUP_TITLES,
    PATH_FIELD_NAMES,
    PATH_FIELD_RULES,
    PROFILE_FIELD_META,
    READONLY_FIELDS,
    check_resolved_path_rule,
)
from spejder.parsers.cv_parser import load_cv_text

__all__ = [
    "GROUP_ORDER",
    "GROUP_TITLES",
    "PROFILE_FIELD_META",
    "READONLY_FIELDS",
    "ProfilePathValidityError",
    "assert_field_meta_complete",
    "build_profile_get_response",
    "check_profile_path_fields",
    "field_metadata_list",
    "groups_metadata",
    "merge_profile_updates",
    "profile_cv_for_use",
    "profile_path_readiness",
    "profile_save_chrome",
    "profile_session_startup",
    "save_profile_updates",
    "skills_sync_from_cv_chrome",
    "validation_errors_by_field",
]

_PATH_STATUS_PROBLEMS = "Path problems — fix invalid paths before saving."


class ProfilePathValidityError(ValueError):
    """Save hard-blocked because one or more path fields are invalid."""

    def __init__(self, message: str, errors: dict[str, str]):
        super().__init__(message)
        self.errors = dict(errors or {})


def assert_field_meta_complete() -> None:
    meta_keys = set(PROFILE_FIELD_META)
    model_keys = set(AppConfig.model_fields)
    if meta_keys != model_keys:
        missing = sorted(model_keys - meta_keys)
        extra = sorted(meta_keys - model_keys)
        raise AssertionError(
            f"PROFILE_FIELD_META mismatch: missing={missing!r} extra={extra!r}"
        )


assert_field_meta_complete()


def field_metadata_list() -> list[dict[str, Any]]:
    fields: list[dict[str, Any]] = []
    for name, meta in PROFILE_FIELD_META.items():
        entry = {"name": name, **meta}
        fields.append(entry)
    return fields


def groups_metadata() -> list[dict[str, str]]:
    return [{"id": group_id, "title": GROUP_TITLES[group_id]} for group_id in GROUP_ORDER]


def _path_field_values(
    profile: AppConfig, values: dict[str, Any] | None = None
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for name in PATH_FIELD_NAMES:
        if values is not None and name in values:
            out[name] = values[name]
        else:
            out[name] = getattr(profile, name, "")
    return out


def check_profile_path_fields(
    profile: AppConfig, values: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Profile-owned path validity after Spejder resolve (ADR-0011)."""
    raw_values = _path_field_values(profile, values)
    fields: dict[str, dict[str, Any]] = {}
    problems: list[str] = []
    for name in PATH_FIELD_NAMES:
        rule = PATH_FIELD_RULES[name]
        entry = check_resolved_path_rule(raw_values.get(name), rule)
        fields[name] = entry
        if not entry["ok"]:
            problems.append(f"{name}: {entry['reason']}")
    has_path_problems = bool(problems)
    status_text = _PATH_STATUS_PROBLEMS if has_path_problems else ""
    return {
        "fields": fields,
        "has_path_problems": has_path_problems,
        "status_text": status_text,
    }


def profile_path_readiness(
    profile: AppConfig, values: dict[str, Any] | None = None
) -> dict[str, Any]:
    """CV readiness flags for other panels (no disk re-check by callers)."""
    raw_values = _path_field_values(profile, values)
    cv_raw = raw_values.get("default_cv_path")
    text = "" if cv_raw is None else str(cv_raw).strip()
    if not text:
        return {
            "cv_readable": False,
            "cv_empty": True,
            "cv_hint": "CV path is empty — set a CV file to sync from CV.",
        }
    entry = check_resolved_path_rule(text, "optional_cv_file")
    if entry["ok"]:
        resolved = resolve_user_path(text)
        loaded = load_cv_text(resolved)
        if loaded.strip():
            return {"cv_readable": True, "cv_empty": False, "cv_hint": ""}
        return {
            "cv_readable": False,
            "cv_empty": False,
            "cv_hint": "CV file is empty or unreadable",
        }
    return {
        "cv_readable": False,
        "cv_empty": False,
        "cv_hint": entry["reason"] or "CV is not readable",
    }


def profile_save_chrome(
    profile: AppConfig,
    *,
    dirty: bool,
    values: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Save button chrome: path-validity gate; never confirm-and-allow."""
    check = check_profile_path_fields(profile, values=values)
    save_clickable = bool(dirty) and not bool(check.get("has_path_problems"))
    return {
        "save_clickable": save_clickable,
        "confirm_and_allow_offered": False,
    }


def profile_session_startup(
    profile: AppConfig,
    *,
    unrelated_field_errors: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Startup land: path problems open Profile first; cues are path-only."""
    del unrelated_field_errors  # Explicitly ignored — path-validity only.
    check = check_profile_path_fields(profile)
    field_cues: dict[str, dict[str, str]] = {}
    for name, entry in (check.get("fields") or {}).items():
        if entry.get("cue") == "invalid":
            field_cues[name] = {
                "cue": "invalid",
                "reason": str(entry.get("reason") or ""),
            }
    has_problems = bool(check.get("has_path_problems"))
    return {
        "open_profile_first": has_problems,
        "status_text": str(check.get("status_text") or "") if has_problems else "",
        "field_cues": field_cues,
    }


def profile_cv_for_use(profile: AppConfig) -> dict[str, Any]:
    """Use-time CV re-check / content fetch for Skills sync-from-CV."""
    readiness = profile_path_readiness(profile)
    if not readiness.get("cv_readable"):
        return {
            "ok": False,
            "text": "",
            "error": str(readiness.get("cv_hint") or "CV is not readable"),
            "readiness": readiness,
        }
    cv_raw = str(getattr(profile, "default_cv_path", "") or "").strip()
    resolved = resolve_user_path(cv_raw)
    text = load_cv_text(resolved)
    # Re-check after load — file may have vanished between readiness and use.
    readiness = profile_path_readiness(profile)
    if not text.strip() or not readiness.get("cv_readable"):
        hint = str(readiness.get("cv_hint") or "").strip() or (
            "CV file is missing or unreadable"
        )
        return {
            "ok": False,
            "text": "",
            "error": hint,
            "readiness": readiness,
        }
    return {
        "ok": True,
        "text": text,
        "error": "",
        "readiness": readiness,
    }


def skills_sync_from_cv_chrome(readiness: dict[str, Any]) -> dict[str, Any]:
    """Skills sync-from-CV enablement from Profile readiness flags only."""
    enabled = bool((readiness or {}).get("cv_readable"))
    hint = str((readiness or {}).get("cv_hint") or "")
    return {"enabled": enabled, "hint": hint}


def build_profile_get_response(runtime_profile: AppConfig) -> dict[str, Any]:
    path_validity = check_profile_path_fields(runtime_profile)
    readiness = profile_path_readiness(runtime_profile)
    return {
        "ok": True,
        "values": runtime_profile.model_dump(),
        "fields": field_metadata_list(),
        "groups": groups_metadata(),
        "path_validity": path_validity,
        "path_readiness": readiness,
        "session_startup": profile_session_startup(runtime_profile),
        "save_chrome": profile_save_chrome(runtime_profile, dirty=False),
        "skills_sync_from_cv": skills_sync_from_cv_chrome(readiness),
    }


def validation_errors_by_field(exc: ValidationError) -> dict[str, str]:
    errors: dict[str, str] = {}
    for err in exc.errors():
        loc = err.get("loc") or ()
        key = str(loc[0]) if loc else "_form"
        msg = str(err.get("msg") or "invalid")
        if key not in errors:
            errors[key] = msg
    return errors


def merge_profile_updates(
    runtime_profile: AppConfig,
    updates: dict[str, Any],
) -> AppConfig:
    if not isinstance(updates, dict):
        raise TypeError("profile save body must be a JSON object")

    unknown = sorted(set(updates) - set(AppConfig.model_fields))
    if unknown:
        raise ValueError(f"unknown profile fields: {', '.join(unknown)}")

    data = runtime_profile.model_dump()
    for key, value in updates.items():
        if key in READONLY_FIELDS:
            continue
        data[key] = value

    for key in READONLY_FIELDS:
        data[key] = getattr(runtime_profile, key)

    return AppConfig.model_validate(data)


def save_profile_updates(
    runtime_profile: AppConfig,
    updates: dict[str, Any],
    profile_path: str,
    reload_runtime_profile: Callable[[], None],
) -> AppConfig:
    """Validate updates, write profile_path, then reload the live runtime object.

    Ordering: merge against the current in-memory profile → path-validity hard
    gate → persist to disk → reload into the live object. Partial updates only
    overwrite keys present in ``updates`` (readonly keys are ignored). If disk
    write succeeds and reload fails, the file is ahead of memory until the next
    successful reload.

    Raises ``ProfilePathValidityError`` when any path field fails its rule so
    known-bad paths cannot be persisted.
    """
    validated = merge_profile_updates(runtime_profile, updates)
    path_check = check_profile_path_fields(validated)
    if path_check.get("has_path_problems"):
        errors = {
            name: str(entry.get("reason") or "invalid path")
            for name, entry in (path_check.get("fields") or {}).items()
            if not entry.get("ok")
        }
        raise ProfilePathValidityError(
            str(path_check.get("status_text") or _PATH_STATUS_PROBLEMS),
            errors=errors,
        )
    validated.save(profile_path)
    reload_runtime_profile()
    return validated
