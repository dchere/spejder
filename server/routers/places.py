"""Place catalog API routes (merge / rename / delete / promote / avoid)."""

from fastapi import APIRouter, Depends, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from spejder.db.places import place_exists
from spejder.db.places_flags import (
    promote_status_for_place_job,
    set_place_avoid,
    set_place_promote,
)
from spejder.jobs import rescore_active_jobs
from spejder.server.context import ServerRuntime, get_runtime
from spejder.workflows.stated_place import catalog_names_for_place_edit

router = APIRouter()


class PlaceMergeRequest(BaseModel):
    place_ids: list[int] = Field(default_factory=list)
    display_name: str = ""


class PlaceRenameRequest(BaseModel):
    place_id: int
    display_name: str = ""


class PlaceDeleteRequest(BaseModel):
    place_id: int


class PlaceDeleteBatchRequest(BaseModel):
    place_ids: list[int] = Field(default_factory=list)


class PlacePromoteRequest(BaseModel):
    place_id: int
    promote: bool


class PlaceAvoidRequest(BaseModel):
    place_id: int
    avoid: bool
    bulk: bool = False


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"ok": False, "error": message})


@router.get("/api/place/matches")
def api_place_matches(
    q: str = Query(""),
    runtime: ServerRuntime = Depends(get_runtime),
):
    matches = catalog_names_for_place_edit(runtime.db_path, q)
    return {"ok": True, "matches": matches}


@router.get("/api/place/promote-status")
def api_place_promote_status(
    job_id: int = Query(...),
    runtime: ServerRuntime = Depends(get_runtime),
):
    jid = int(job_id)
    if jid <= 0:
        return _error(400, "job_id is required")
    status = promote_status_for_place_job(runtime.db_path, jid)
    return {"ok": True, **status}


@router.post("/api/place/promote")
def api_place_promote(
    body: PlacePromoteRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    place_id = int(body.place_id)
    if place_id <= 0:
        return _error(400, "place_id is required")
    if not place_exists(runtime.db_path, place_id):
        return _error(400, f"place_id not found: {place_id}")
    try:
        result = set_place_promote(
            runtime.db_path, place_id, bool(body.promote), touch=True
        )
    except ValueError as exc:
        return _error(400, str(exc))
    if result.get("changed"):
        rescored = rescore_active_jobs(runtime.db_path, runtime.runtime_profile)
        print(
            f"API: rescore_active_jobs after place promote "
            f"(place_id={place_id}, rescored={rescored})"
        )
        runtime.queue_dashboard_rebuild(
            reason=(
                f"place {place_id} "
                f"{'promoted' if body.promote else 'unpromoted'}"
            )
        )
    return {"ok": True, **result}


@router.post("/api/place/avoid")
def api_place_avoid(
    body: PlaceAvoidRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    place_id = int(body.place_id)
    if place_id <= 0:
        return _error(400, "place_id is required")
    if not place_exists(runtime.db_path, place_id):
        return _error(400, f"place_id not found: {place_id}")
    try:
        result = set_place_avoid(
            runtime.db_path,
            place_id,
            bool(body.avoid),
            bulk=bool(body.bulk),
        )
    except ValueError as exc:
        return _error(400, str(exc))
    if result.get("changed"):
        runtime.queue_dashboard_rebuild(
            reason=(
                f"place {place_id} "
                f"{'avoided' if body.avoid else 'unavoided'}"
            )
        )
    return {"ok": True, **result}


@router.post("/api/place/merge")
def api_place_merge(
    body: PlaceMergeRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    from spejder.workflows.place_catalog import merge_places

    display_name = (body.display_name or "").strip()
    ids = [int(pid) for pid in (body.place_ids or []) if int(pid) > 0]
    seen: set[int] = set()
    unique_ids: list[int] = []
    for pid in ids:
        if pid in seen:
            continue
        seen.add(pid)
        unique_ids.append(pid)
    if len(unique_ids) < 2:
        return _error(400, "Select at least two places to merge")
    if not display_name:
        return _error(400, "display_name is required")
    for pid in unique_ids:
        if not place_exists(runtime.db_path, pid):
            return _error(400, f"place_id not found: {pid}")
    try:
        result = merge_places(runtime.db_path, unique_ids, display_name)
    except ValueError as exc:
        return _error(400, str(exc))
    runtime.queue_dashboard_rebuild(reason="place merge")
    return {"ok": True, **result}


@router.post("/api/place/rename")
def api_place_rename(
    body: PlaceRenameRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    from spejder.workflows.place_catalog import rename_place

    display_name = (body.display_name or "").strip()
    place_id = int(body.place_id)
    if place_id <= 0:
        return _error(400, "place_id is required")
    if not display_name:
        return _error(400, "display_name is required")
    if not place_exists(runtime.db_path, place_id):
        return _error(400, f"place_id not found: {place_id}")
    try:
        result = rename_place(runtime.db_path, place_id, display_name)
    except ValueError as exc:
        return _error(400, str(exc))
    runtime.queue_dashboard_rebuild(reason="place rename")
    return {"ok": True, **result}


@router.post("/api/place/delete")
def api_place_delete(
    body: PlaceDeleteRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    from spejder.db.places import count_place_jobs
    from spejder.workflows.place_catalog import delete_place

    place_id = int(body.place_id)
    if place_id <= 0:
        return _error(400, "place_id is required")
    jobs_before = 0
    if place_exists(runtime.db_path, place_id):
        jobs_before = count_place_jobs(runtime.db_path, place_id)
    result = delete_place(runtime.db_path, place_id)
    if not result.get("already_gone"):
        runtime.queue_dashboard_rebuild(reason="place delete")
    return {
        "ok": True,
        **result,
        "jobs_before": jobs_before,
    }


@router.post("/api/place/delete-batch")
def api_place_delete_batch(
    body: PlaceDeleteBatchRequest,
    runtime: ServerRuntime = Depends(get_runtime),
):
    from spejder.workflows.place_catalog import delete_places

    ids = [int(pid) for pid in (body.place_ids or []) if int(pid) > 0]
    seen: set[int] = set()
    unique_ids: list[int] = []
    for pid in ids:
        if pid in seen:
            continue
        seen.add(pid)
        unique_ids.append(pid)
    if not unique_ids:
        return _error(400, "Select at least one place to delete")
    result = delete_places(runtime.db_path, unique_ids)
    if result.get("deleted_ids"):
        runtime.queue_dashboard_rebuild(reason="place delete batch")
    return {"ok": True, **result}
