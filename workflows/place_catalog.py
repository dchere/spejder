"""Place catalog orchestration: Stop-promote, Avoid dialog, merge/rename/delete, prune."""

from __future__ import annotations

from typing import Callable

from spejder.db.places_flags import (
    promote_status_for_place_job,
    set_place_avoid,
    set_place_promote,
)
from spejder.db.places_mutations import (
    delete_place_row,
    delete_place_rows,
    merge_place_rows,
    prune_empty_places,
    rename_place_row,
)
from spejder.jobs.deduplication import merge_duplicate_positions

StageCallback = Callable[[str, str], None]


def apply_place_stop_promote_choice(
    db_path: str, job_id: int, *, keep: bool
) -> dict:
    """Operator answer to the Stop keep-promoting ask for a place membership job.

    Keep: Promote stays on, Touched on.
    Discard: Promote off, Touched on.
    """
    status = promote_status_for_place_job(db_path, int(job_id))
    place_id = status.get("place_id")
    if place_id is None:
        return {
            "job_id": int(job_id),
            "place_id": None,
            "changed": False,
            "keep": bool(keep),
        }
    result = set_place_promote(
        db_path, int(place_id), promote=bool(keep), touch=True
    )
    return {
        "job_id": int(job_id),
        "place_id": int(place_id),
        "keep": bool(keep),
        **result,
    }


def apply_place_avoid_dialog(
    db_path: str, place_id: int, *, avoid: bool, choice: str
) -> dict:
    """Operator Yes / No / Cancel answer on the Places Avoid dialog.

    choice is 'yes', 'no', or 'cancel'. Cancel leaves flag and viewed unchanged.
    """
    normalized = (choice or "").strip().lower()
    if normalized == "cancel":
        return {
            "place_id": int(place_id),
            "avoid": bool(avoid),
            "choice": "cancel",
            "changed": False,
            "jobs_updated": 0,
        }
    if normalized == "yes":
        result = set_place_avoid(db_path, int(place_id), bool(avoid), bulk=True)
        return {"choice": "yes", **result}
    if normalized == "no":
        result = set_place_avoid(db_path, int(place_id), bool(avoid), bulk=False)
        return {"choice": "no", **result}
    raise ValueError(f"Unsupported Avoid dialog choice: {choice!r}")


def run_empty_place_prune(
    db_path: str,
    *,
    on_stage: StageCallback | None = None,
) -> list[int]:
    """Emit ``empty_places`` then prune zero-job catalog places (full catalog)."""
    if on_stage is not None:
        on_stage("empty_places", "Pruning empty places")
    return prune_empty_places(db_path)


def merge_places(
    db_path: str,
    place_ids: list[int],
    display_name: str,
) -> dict:
    """Merge 2+ catalog places; always run position dedupe afterward."""
    result = merge_place_rows(db_path, place_ids, display_name)
    dedupe = merge_duplicate_positions(db_path)
    pruned = prune_empty_places(db_path, result.get("deleted_ids") or [])
    return {
        **result,
        "dedupe": dedupe,
        "pruned_empty_ids": pruned,
    }


def rename_place(db_path: str, place_id: int, display_name: str) -> dict:
    """Change display name, rewrite member jobs, ensure display is an alias."""
    return rename_place_row(db_path, place_id, display_name)


def delete_place(db_path: str, place_id: int) -> dict:
    """Delete catalog place + membership jobs. Idempotent if already gone."""
    return delete_place_row(db_path, place_id)


def delete_places(db_path: str, place_ids: list[int]) -> dict:
    """Delete many catalog places + membership jobs in one DB transaction."""
    return delete_place_rows(db_path, place_ids)


__all__ = [
    "apply_place_stop_promote_choice",
    "apply_place_avoid_dialog",
    "run_empty_place_prune",
    "merge_places",
    "rename_place",
    "delete_place",
    "delete_places",
]
