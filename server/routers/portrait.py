"""Portrait / Reflection / voice bootstrap API routes (ADR-0003 / ADR-0006 / ADR-0007 / ADR-0008)."""

from fastapi import APIRouter, Body, Depends, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from spejder.llm import LocalLLM
from spejder.server.context import ServerRuntime, get_runtime
from spejder.workflows import bootstrap_blocks as bp
from spejder.workflows.user_portrait import (
    load_portrait,
    portrait_file_path,
    portrait_has_context,
)

router = APIRouter()


class PortraitSaveRequest(BaseModel):
    text: str
    block_id: str = "portrait"
    accept: bool = False


class PortraitBlockActionRequest(BaseModel):
    block_id: str = "portrait"
    mode: str = ""


@router.get("/api/portrait")
def api_portrait_get(runtime: ServerRuntime = Depends(get_runtime)):
    text = load_portrait(portrait_file_path(runtime.runtime_profile))
    return {"ok": True, "text": text}


@router.get("/api/portrait/block")
def api_portrait_block_get(
    block_id: str = Query("portrait"),
    runtime: ServerRuntime = Depends(get_runtime),
):
    text = bp.display_block_text(block_id, runtime.runtime_profile)
    return {"ok": True, "text": text, "block_id": block_id}


@router.get("/api/portrait/progress-status")
def api_portrait_progress_status(
    block_id: str = Query("portrait"),
    runtime: ServerRuntime = Depends(get_runtime),
):
    """ADR-0010: polled prepare progress (phase + soft ETA when measurable)."""
    payload = bp.progress_status(
        (block_id or "portrait").strip() or "portrait",
        runtime.runtime_profile,
    )
    return dict(payload)


@router.post("/api/portrait/save")
def api_portrait_save(
    req: PortraitSaveRequest, runtime: ServerRuntime = Depends(get_runtime)
):
    block_id = (req.block_id or "portrait").strip() or "portrait"
    try:
        if req.accept:
            bp.accept_block(block_id, runtime.runtime_profile, req.text)
        else:
            bp.save_block_text(block_id, runtime.runtime_profile, req.text)
    except ValueError as exc:
        # ADR-0008: Reflection accept without a real report must not invent/bump.
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": str(exc)},
        )
    chrome = bp.chrome_state(block_id, runtime.runtime_profile, textarea=req.text)
    print(f"API: saved block {block_id} (chars={len(req.text)}, accept={req.accept})")
    return {
        "ok": True,
        "text": req.text,
        "block_id": block_id,
        "accept": bool(req.accept),
        "update_enabled": bool(chrome.get("update_enabled")),
        "update_hint": chrome.get("update_hint") or "",
    }


def _run_block_action(runtime: ServerRuntime, block_id: str, mode: str):
    if not runtime.model_path:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "error": "default_model is not configured in profile"},
        )
    if block_id in ("portrait", "reflection") and not portrait_has_context(
        runtime.db_path, runtime.runtime_profile
    ):
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "error": "no portrait data (CV, skills, or applied jobs required)",
            },
        )
    llm = LocalLLM(
        model_path=runtime.model_path,
        n_ctx=int(runtime.runtime_profile.n_ctx),
        verbose=runtime.cli_verbose,
    )
    try:
        if mode == "update":
            result = bp.prepare_update(
                block_id, runtime.db_path, runtime.runtime_profile, llm
            )
        else:
            result = bp.prepare_generate(
                block_id, runtime.db_path, runtime.runtime_profile, llm
            )
    except bp.BlockBusyError as exc:
        return JSONResponse(
            status_code=409,
            content={"ok": False, "error": str(exc)},
        )
    except ValueError as exc:
        return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
    except bp.ReflectionInsufficientError as exc:
        # ADR-0008: insufficient/skip — not accept-ready; surface on the block.
        print(f"API: portrait {mode} insufficient for {block_id}: {exc}")
        return JSONResponse(status_code=400, content={"ok": False, "error": str(exc)})
    except bp.BootstrapBlockPrepareError as exc:
        # ADR-0007 / ADR-0008 hard-fail: try-again / help-fix; no invented draft.
        print(f"API: portrait {mode} failed for {block_id}: {exc}")
        return JSONResponse(status_code=500, content={"ok": False, "error": str(exc)})
    except Exception as exc:
        print(f"API: portrait {mode} failed for {block_id}: {exc}")
        if block_id == "portrait":
            error = (
                f"Self-introduction {mode} failed: {exc}. "
                "Saved Self-introduction is unchanged. "
                "Please try again or get help fixing."
            )
        elif block_id == "reflection":
            error = (
                f"Reflection {mode} failed: {exc}. "
                "Saved Reflection is unchanged. "
                "Please try again or get help fixing."
            )
        else:
            error = f"{block_id} {mode} failed: {exc}"
        return JSONResponse(
            status_code=500,
            content={"ok": False, "error": error},
        )
    print(
        f"API: {block_id} {mode} draft generated "
        f"(chars={len(result.get('draft') or '')})"
    )
    payload = {
        "ok": True,
        "draft": result.get("draft", ""),
        "committed": result.get("committed", ""),
        "diff_html": result.get("diff_html", ""),
        "block_id": block_id,
    }
    soft_note = (result.get("soft_note") or "").strip()
    if soft_note:
        payload["soft_note"] = soft_note
    return payload


@router.post("/api/portrait/update")
def api_portrait_update(
    req: PortraitBlockActionRequest, runtime: ServerRuntime = Depends(get_runtime)
):
    block_id = (req.block_id or "portrait").strip() or "portrait"
    return _run_block_action(runtime, block_id, "update")


@router.post("/api/portrait/generate")
def api_portrait_generate(
    runtime: ServerRuntime = Depends(get_runtime),
    req: PortraitBlockActionRequest = Body(default_factory=PortraitBlockActionRequest),
):
    block_id = (req.block_id or "portrait").strip() or "portrait"
    acquired_legacy = False
    if block_id == "portrait":
        acquired_legacy = runtime.portrait_generate_lock.acquire(blocking=False)
        if not acquired_legacy:
            return JSONResponse(
                status_code=409,
                content={"ok": False, "error": "portrait generation already in progress"},
            )
    try:
        return _run_block_action(runtime, block_id, "generate")
    finally:
        if acquired_legacy:
            runtime.portrait_generate_lock.release()
