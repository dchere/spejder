"""Profile GET/save API routes."""

from typing import Any

from fastapi import APIRouter, Body, Depends
from fastapi.responses import JSONResponse
from pydantic import ValidationError

from spejder.managers.profile_editor import (
    ProfilePathValidityError,
    build_profile_get_response,
    check_profile_path_fields,
    profile_save_chrome,
    save_profile_updates,
    validation_errors_by_field,
)
from spejder.server.context import ServerRuntime, get_runtime

router = APIRouter()


@router.get("/api/profile")
def api_profile_get(runtime: ServerRuntime = Depends(get_runtime)):
    return build_profile_get_response(runtime.runtime_profile)


@router.post("/api/profile/check-paths")
def api_profile_check_paths(
    payload: Any = Body(...), runtime: ServerRuntime = Depends(get_runtime)
):
    """Live path-validity check for Profile leave/change (ADR-0011)."""
    if not isinstance(payload, dict):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "body must be a JSON object"},
        )
    values = payload.get("values")
    if values is not None and not isinstance(values, dict):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "values must be a JSON object"},
        )
    dirty = bool(payload.get("dirty"))
    path_validity = check_profile_path_fields(
        runtime.runtime_profile,
        values=values,
    )
    return {
        "ok": True,
        "path_validity": path_validity,
        "save_chrome": profile_save_chrome(
            runtime.runtime_profile,
            dirty=dirty,
            values=values,
        ),
    }


@router.post("/api/profile/save")
def api_profile_save(
    payload: Any = Body(...), runtime: ServerRuntime = Depends(get_runtime)
):
    if not isinstance(payload, dict):
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": "body must be a JSON object"},
        )
    try:
        save_profile_updates(
            runtime.runtime_profile,
            payload,
            runtime.profile_path,
            runtime.reload_runtime_profile,
        )
    except ProfilePathValidityError as exc:
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "error": str(exc) or "Path problems — fix invalid paths before saving.",
                "errors": exc.errors,
            },
        )
    except ValidationError as exc:
        return JSONResponse(
            status_code=400,
            content={
                "ok": False,
                "error": "validation failed",
                "errors": validation_errors_by_field(exc),
            },
        )
    except (ValueError, TypeError) as exc:
        return JSONResponse(
            status_code=400,
            content={"ok": False, "error": str(exc)},
        )
    except OSError as exc:
        print(f"API: profile save disk error: {exc}")
        return JSONResponse(
            status_code=500,
            content={"ok": False, "error": "failed to write profile"},
        )
    print(f"API: saved profile to {runtime.profile_path}")
    refreshed = build_profile_get_response(runtime.runtime_profile)
    return {
        "ok": True,
        "values": refreshed["values"],
        "path_validity": refreshed["path_validity"],
        "save_chrome": refreshed["save_chrome"],
        "session_startup": refreshed["session_startup"],
    }
