"""ADR-0010: per-block prepare progress phase + soft ETA for polled progress-status."""

from __future__ import annotations

import threading
import time
from typing import Any

from spejder.config import AppConfig
from spejder.workflows.progress_eta import format_skills_stage_message
from spejder.workflows.user_portrait import portrait_file_path

# Self-introduction prepare phases (product language).
PHASE_TRANSLATING_LETTERS = "translating letters"
PHASE_MERGING_META_COVER = "merging meta-cover"
PHASE_SCRUBBING = "scrubbing"
PHASE_FITTING_CONTEXT = "fitting context"
PHASE_CALLING_MODEL = "calling model"
PHASE_REVIEWING_DRAFT = "reviewing draft"

# Reflection / Voice product-language phases for their real prepare steps.
PHASE_ASSEMBLING_CORPUS = "assembling corpus"
PHASE_SHAPING_OUTPUT = "shaping output"

_MIN_SAMPLES_FOR_ETA = 3
_ETA_WINDOW = 8
_SAMPLE_CAP = 32

_guard = threading.Lock()
# block_id → live / last chrome state for that process.
_progress: dict[str, dict[str, Any]] = {}
# sample_key → recent whole-run durations (seconds).
_timing_samples: dict[str, list[float]] = {}


def _sample_key(block_id: str, profile: AppConfig) -> str:
    try:
        path = portrait_file_path(profile)
    except Exception:  # noqa: BLE001 — fall back when profile path is incomplete
        path = str(getattr(profile, "default_portrait_path", "") or "")
    return f"{path}::{block_id}"


def begin_progress(block_id: str, profile: AppConfig) -> None:
    """Mark a block busy for progress-status polls (call after the busy lock is held)."""
    with _guard:
        _progress[block_id] = {
            "in_progress": True,
            "phase": "",
            "error": "",
            "started_at": time.monotonic(),
            "sample_key": _sample_key(block_id, profile),
        }


def set_progress_phase(block_id: str, phase: str) -> None:
    """Advance the server-owned prepare phase while the block is in progress."""
    text = (phase or "").strip()
    with _guard:
        state = _progress.get(block_id)
        if not state or not state.get("in_progress"):
            return
        state["phase"] = text
        state["error"] = ""


def finish_progress(
    block_id: str,
    profile: AppConfig,
    *,
    elapsed: float | None = None,
) -> None:
    """Clear in-progress state after a successful prepare; optionally store a timing sample."""
    key = _sample_key(block_id, profile)
    with _guard:
        if elapsed is not None and float(elapsed) > 0:
            samples = _timing_samples.setdefault(key, [])
            samples.append(float(elapsed))
            del samples[:-_SAMPLE_CAP]
        _progress[block_id] = {
            "in_progress": False,
            "phase": "",
            "error": "",
            "started_at": None,
            "sample_key": key,
        }


def fail_progress(block_id: str, profile: AppConfig, error: str) -> None:
    """Replace in-progress phase with error chrome in the shared status payload."""
    text = (error or "").strip() or "prepare failed"
    with _guard:
        _progress[block_id] = {
            "in_progress": False,
            "phase": "",
            "error": text,
            "started_at": None,
            "sample_key": _sample_key(block_id, profile),
        }


def record_progress_timing_sample(
    block_id: str,
    profile: AppConfig,
    seconds: float,
) -> None:
    """Record a whole-run duration sample so soft ETA becomes measurable."""
    key = _sample_key(block_id, profile)
    with _guard:
        samples = _timing_samples.setdefault(key, [])
        samples.append(max(0.0, float(seconds)))
        del samples[:-_SAMPLE_CAP]


def _eta_from_samples(samples: list[float], started_at: float | None) -> float | None:
    if len(samples) < _MIN_SAMPLES_FOR_ETA:
        return None
    window = samples[-_ETA_WINDOW:]
    mean = sum(window) / len(window)
    if mean <= 0:
        return None
    if started_at is None:
        return mean
    elapsed = max(0.0, time.monotonic() - float(started_at))
    remaining = mean - elapsed
    # Past the soft estimate → phase-only (no invented floor ETA).
    if remaining <= 0:
        return None
    return remaining


def progress_status(block_id: str, profile: AppConfig) -> dict[str, Any]:
    """Polled progress-status for a bootstrap block (ADR-0010 transport)."""
    with _guard:
        state = dict(_progress.get(block_id) or {})
        key = str(state.get("sample_key") or _sample_key(block_id, profile))
        samples = list(_timing_samples.get(key, []))

    in_progress = bool(state.get("in_progress"))
    phase = str(state.get("phase") or "").strip()
    error = str(state.get("error") or "").strip()

    if not in_progress:
        if error:
            return {
                "in_progress": False,
                "phase": "",
                "message": error,
                "error": error,
                "eta_seconds": None,
            }
        return {
            "in_progress": False,
            "phase": "",
            "message": "",
            "eta_seconds": None,
        }

    started_at = state.get("started_at")
    eta = _eta_from_samples(samples, float(started_at) if started_at is not None else None)
    message = format_skills_stage_message(eta_s=eta, base=phase) if phase else ""
    return {
        "in_progress": True,
        "phase": phase,
        "message": message,
        "eta_seconds": eta,
    }
