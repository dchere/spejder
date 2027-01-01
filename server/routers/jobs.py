"""Job pipeline API routes (feedback, applied, interview, viewed, hidden, delete)."""

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from spejder.db import (
    clean_job_skills,
    delete_jobs,
    get_job_link,
    set_job_applied,
    set_job_company_feedback,
    set_job_feedback,
    set_job_hidden,
    set_job_interview_stopped,
    set_job_on_interview,
    set_job_place,
    set_job_viewed,
)
from spejder.db.places import place_for_operator_edit
from spejder.server.context import ServerRuntime, get_runtime

router = APIRouter()


class FeedbackRequest(BaseModel):
    job_id: int = 0
    signal: str


class AppliedRequest(BaseModel):
    job_id: int = 0
    applied: bool


class InterviewRequest(BaseModel):
    job_id: int = 0
    on_interview: bool


class InterviewStoppedRequest(BaseModel):
    job_id: int = 0
    stopped: bool


class InterviewFeedbackRequest(BaseModel):
    job_id: int = 0
    feedback: str


class ViewedRequest(BaseModel):
    job_id: int = 0
    viewed: bool


class HiddenRequest(BaseModel):
    job_id: int = 0
    hidden: bool


class DeleteJobRequest(BaseModel):
    job_id: int = 0


class CleanSkillsRequest(BaseModel):
    job_id: int = 0
    preserve_viewed: bool = False


class JobPlaceEditRequest(BaseModel):
    job_id: int = 0
    place: str = ""
    value: str = ""


@router.post("/api/feedback")
def api_feedback(req: FeedbackRequest, runtime: ServerRuntime = Depends(get_runtime)):
    signal = req.signal.strip().lower()
    if signal not in {"relevant", "not relevant"}:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "signal must be 'relevant' or 'not relevant'"},
        )

    set_job_feedback(runtime.db_path, req.job_id, signal)
    print(f"API: Set feedback signal={signal} for job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(reason=f"feedback {signal} on job {req.job_id}")
    return {"ok": True, "job_id": req.job_id, "signal": signal, "profile_learning": {"queued": True}}


@router.post("/api/applied")
def api_applied(req: AppliedRequest, runtime: ServerRuntime = Depends(get_runtime)):
    set_job_applied(runtime.db_path, req.job_id, req.applied)
    print(f"API: Set applied={req.applied} for job_id={req.job_id}")
    learning_info = {"queued": req.applied} if req.applied else None
    if req.applied:
        runtime.queue_dashboard_rebuild(reason=f"applied to job {req.job_id}")
    else:
        runtime.queue_dashboard_rebuild(reason=f"unapplied job {req.job_id}")
    return {"ok": True, "job_id": req.job_id, "applied": req.applied, "profile_learning": learning_info}


@router.post("/api/interview")
def api_interview(req: InterviewRequest, runtime: ServerRuntime = Depends(get_runtime)):
    saved = set_job_on_interview(runtime.db_path, req.job_id, req.on_interview)
    if not saved:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job not found or not applied"},
        )
    print(f"API: Set on_interview={req.on_interview} for job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(
        reason=f"interview {'on' if req.on_interview else 'off'} job {req.job_id}"
    )
    return {"ok": True, "job_id": req.job_id, "on_interview": req.on_interview}


@router.post("/api/interview/stopped")
def api_interview_stopped(
    req: InterviewStoppedRequest, runtime: ServerRuntime = Depends(get_runtime)
):
    saved = set_job_interview_stopped(runtime.db_path, req.job_id, req.stopped)
    if not saved:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job not found or not applied"},
        )
    print(f"API: Set interview_stopped={req.stopped} for job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(
        reason=f"interview stopped {'on' if req.stopped else 'off'} job {req.job_id}"
    )
    return {"ok": True, "job_id": req.job_id, "stopped": req.stopped}


@router.post("/api/interview/feedback")
def api_interview_feedback(
    req: InterviewFeedbackRequest, runtime: ServerRuntime = Depends(get_runtime)
):
    saved = set_job_company_feedback(runtime.db_path, req.job_id, req.feedback.strip())
    if not saved:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job not found, not applied, or not stopped"},
        )
    print(f"API: Set company_feedback for job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(reason=f"company feedback job {req.job_id}")
    return {"ok": True, "job_id": req.job_id, "feedback": req.feedback.strip()}


@router.post("/api/viewed")
def api_viewed(req: ViewedRequest, runtime: ServerRuntime = Depends(get_runtime)):
    print(f"API: Marked job_id={req.job_id} as viewed={req.viewed}")
    set_job_viewed(runtime.db_path, req.job_id, req.viewed)
    runtime.queue_dashboard_rebuild(reason=f"job {req.job_id} marked viewed")
    return {"ok": True, "job_id": req.job_id, "viewed": req.viewed}


@router.post("/api/hidden")
def api_hidden(req: HiddenRequest, runtime: ServerRuntime = Depends(get_runtime)):
    print(f"API: Marked job_id={req.job_id} as hidden={req.hidden}")
    set_job_hidden(runtime.db_path, req.job_id, req.hidden)
    reason = (
        f"job {req.job_id} marked hidden"
        if req.hidden
        else f"job {req.job_id} unhidden"
    )
    runtime.queue_dashboard_rebuild(reason=reason)
    return {"ok": True, "job_id": req.job_id, "hidden": req.hidden}


@router.post("/api/job/delete")
def api_job_delete(req: DeleteJobRequest, runtime: ServerRuntime = Depends(get_runtime)):
    if req.job_id <= 0:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job_id must be a positive integer"},
        )
    if get_job_link(runtime.db_path, req.job_id) is None:
        return JSONResponse(
            status_code=404,
            content={"ok": False, "error": "job not found"},
        )
    delete_jobs(runtime.db_path, [req.job_id])
    print(f"API: Deleted job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(reason=f"job {req.job_id} deleted")
    return {"ok": True, "job_id": req.job_id}


@router.post("/api/job/place")
def api_job_place(req: JobPlaceEditRequest, runtime: ServerRuntime = Depends(get_runtime)):
    typed = (req.place or req.value or "").strip()
    if req.job_id <= 0:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job_id must be a positive integer"},
        )
    if not typed:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "place is required"},
        )
    stored = place_for_operator_edit(runtime.db_path, typed)
    if not set_job_place(runtime.db_path, req.job_id, stored):
        return JSONResponse(
            status_code=404,
            content={"ok": False, "error": "job not found"},
        )
    runtime.queue_dashboard_rebuild(reason=f"job {req.job_id} place edited")
    return {"ok": True, "job_id": req.job_id, "place": stored}


@router.post("/api/job/clean-skills")
def api_job_clean_skills(req: CleanSkillsRequest, runtime: ServerRuntime = Depends(get_runtime)):
    if req.job_id <= 0:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "job_id must be a positive integer"},
        )
    result = clean_job_skills(
        runtime.db_path,
        req.job_id,
        preserve_viewed=bool(req.preserve_viewed),
    )
    if result is None:
        return JSONResponse(
            status_code=404,
            content={"ok": False, "error": "job not found"},
        )
    print(f"API: Cleaned skills for job_id={req.job_id}")
    runtime.queue_dashboard_rebuild(reason=f"job {req.job_id} skills cleaned")
    if runtime.skills_rematerialize is not None:
        runtime.skills_rematerialize.ensure(req.job_id)
    return {
        "ok": True,
        "job_id": req.job_id,
        "viewed_cleared": bool(result["viewed_cleared"]),
    }
