"""Applied-job extras API (manual raw-text, cover letter)."""

from fastapi import APIRouter, Depends
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from spejder.db import (
    append_applied_job_raw_text,
    clear_job_skills_for_job,
    get_all_applied_jobs,
    set_job_cover_letter_requested,
    set_job_place,
    update_job_cover_letter_text,
)
from spejder.llm import LocalLLM
from spejder.parsers.web_parser import _get_position_page_fetched_text
from spejder.server.context import ServerRuntime, get_runtime
from spejder.workflows.job_enrichment import (
    _translate_text_to_english_if_needed,
    materialize_job_skills,
)
from spejder.workflows.stated_place import retry_stated_then_alias_place

router = APIRouter()


class AppliedRawTextRequest(BaseModel):
    job_id: int = 0
    text: str


class CoverLetterRequestToggle(BaseModel):
    job_id: int = 0
    requested: bool


class CoverLetterSaveRequest(BaseModel):
    job_id: int = 0
    text: str


@router.post("/api/applied/raw-text")
def api_applied_raw_text(req: AppliedRawTextRequest, runtime: ServerRuntime = Depends(get_runtime)):
    source_text = req.text.strip()
    if not source_text:
        return JSONResponse(status_code=400, content={"ok": False, "error": "text is required"})

    stored_text = _translate_text_to_english_if_needed(
        source_text, runtime_profile=runtime.runtime_profile
    )

    saved = append_applied_job_raw_text(runtime.db_path, req.job_id, stored_text)
    print(f"API: append_applied_job_raw_text job_id={req.job_id} saved={saved}")
    if not saved:
        return JSONResponse(
            status_code=400, content={"ok": False, "error": "job not found or not applied"}
        )

    clear_job_skills_for_job(runtime.db_path, req.job_id)
    llm_for_manual = (
        LocalLLM(
            model_path=runtime.model_path,
            n_ctx=int(runtime.runtime_profile.n_ctx),
            verbose=runtime.cli_verbose,
        )
        if runtime.model_path
        else None
    )

    applied_rows = get_all_applied_jobs(runtime.db_path, limit=0)
    target_row = next((r for r in applied_rows if int(r.get("id", 0) or 0) == req.job_id), None)

    if target_row is not None:
        raw_text = str(target_row.get("raw_text") or "")
        position_link = str(target_row.get("position_link") or "")
        page_text = ""
        if position_link:
            page_text = _get_position_page_fetched_text(position_link)
        # Stated labels live on the source description and fetched page, before translation.
        available_text = " ".join(part for part in (source_text, raw_text) if part)
        retried = retry_stated_then_alias_place(
            runtime.db_path,
            stored_place=str(target_row.get("place") or ""),
            available_text=available_text,
            position_link=position_link,
            page_text=page_text,
        )
        if retried:
            set_job_place(runtime.db_path, req.job_id, retried)
            target_row["place"] = retried
        materialize_job_skills(
            runtime.db_path,
            target_row,
            llm=llm_for_manual,
            runtime_profile=runtime.runtime_profile,
            rescore=True,
            first_materialize=True,
        )
        runtime.queue_dashboard_rebuild(reason=f"manual raw text job {req.job_id}")
        return {
            "ok": True,
            "job_id": req.job_id,
            "signal": "applied_raw_text_added",
            "profile_learning": None,
        }

    print(f"API: applied raw-text job_id={req.job_id} saved but row missing for materialize")
    return JSONResponse(
        status_code=500,
        content={
            "ok": False,
            "error": "job saved but enrichment row missing; skills cache was cleared",
        },
    )


@router.post("/api/applied/cover-letter/request")
def api_applied_cover_letter_request(
    req: CoverLetterRequestToggle, runtime: ServerRuntime = Depends(get_runtime)
):
    saved = set_job_cover_letter_requested(runtime.db_path, req.job_id, req.requested)
    print(
        f"API: set_job_cover_letter_requested job_id={req.job_id} "
        f"requested={req.requested} saved={saved}"
    )
    if not saved:
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "error": "job not found, not applied, or cover letter already saved",
            },
        )
    runtime.queue_dashboard_rebuild(
        reason=f"cover letter requested={'on' if req.requested else 'off'} job {req.job_id}"
    )
    return {"ok": True, "job_id": req.job_id, "requested": req.requested}


@router.post("/api/applied/cover-letter")
def api_applied_cover_letter(
    req: CoverLetterSaveRequest, runtime: ServerRuntime = Depends(get_runtime)
):
    text = req.text.strip()
    if not text:
        return JSONResponse(status_code=400, content={"ok": False, "error": "text is required"})

    # Editable after first save (ADR-0003): always bump job updated_at for day windows.
    saved = update_job_cover_letter_text(runtime.db_path, req.job_id, text)
    print(f"API: update_job_cover_letter_text job_id={req.job_id} saved={saved}")
    if not saved:
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "error": "job not found",
            },
        )
    runtime.queue_dashboard_rebuild(reason=f"cover letter job {req.job_id}")
    return {"ok": True, "job_id": req.job_id, "signal": "cover_letter_saved"}
