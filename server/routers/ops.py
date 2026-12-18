"""Ops API routes (report rebuild, inbox sync, shutdown) and company/place pages."""

import html as html_lib
import json
import os
from email.utils import formatdate
from typing import Optional

from fastapi import APIRouter, Depends
from fastapi.responses import HTMLResponse, JSONResponse

from spejder.db import (
    get_jobs_by_company,
    get_jobs_by_place,
    get_viewed_today_jobs,
    local_day_start_utc_iso,
)
from spejder.db.companies import get_company_alias_raws, resolve_company
from spejder.db.places import get_place_alias_raws, place_alias_key, resolve_place
from spejder.managers.dashboard_cards import _build_job_cards
from spejder.managers.dashboard_manager import _render_company_dashboard_html
from spejder.managers.dashboard_sorting import (
    _sort_applied_positions,
    _sort_positions_unviewed_then_score,
)
from spejder.managers.dashboard_templates import jinja_env
from spejder.server.context import ServerRuntime, get_runtime

router = APIRouter()


def _filter_place_page_aliases(
    place_label: str, aliases: Optional[list[str]]
) -> list[str]:
    display_key = place_alias_key(place_label)
    out: list[str] = []
    for raw in aliases or []:
        text = str(raw or "").strip()
        if not text:
            continue
        if place_alias_key(text) == display_key:
            continue
        out.append(text)
    return out


def _render_place_dashboard_html(
    place_name: str,
    place_items: list[dict],
    viewed_today_order: Optional[dict[int, int]] = None,
    place_id: Optional[int] = None,
    aliases: Optional[list[str]] = None,
) -> str:
    place_label = (place_name or "").strip() or "Unknown place"
    safe_place_label = html_lib.escape(place_label)
    place_label_js = html_lib.escape(json.dumps(place_label), quote=True)
    alias_list = _filter_place_page_aliases(place_label, aliases)
    order = viewed_today_order or {}
    viewed_today_ids = set(order.keys())
    applied_items = [
        item
        for item in place_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("on_interview", 0) or 0) == 0
        and int(item.get("interview_stopped", 0) or 0) == 0
    ]
    interview_items = [
        item
        for item in place_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("on_interview", 0) or 0) == 1
    ]
    stopped_items = [
        item
        for item in place_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("interview_stopped", 0) or 0) == 1
    ]
    viewed_today_items = [
        item
        for item in place_items
        if int(item.get("id", 0) or 0) in viewed_today_ids
        and int(item.get("applied", 0) or 0) == 0
    ]
    viewed_today_items.sort(
        key=lambda item: order.get(int(item.get("id", 0) or 0), 10**9)
    )
    relevant_items = [
        item
        for item in place_items
        if int(item.get("id", 0) or 0) not in viewed_today_ids
        and str(item.get("category", "")).strip().lower() == "relevant"
        and int(item.get("applied", 0) or 0) != 1
    ]
    not_relevant_items = [
        item
        for item in place_items
        if int(item.get("id", 0) or 0) not in viewed_today_ids
        and str(item.get("category", "")).strip().lower() == "not relevant"
        and int(item.get("applied", 0) or 0) != 1
    ]

    relevant_items = _sort_positions_unviewed_then_score(relevant_items)
    not_relevant_items = _sort_positions_unviewed_then_score(not_relevant_items)
    applied_items = _sort_applied_positions(applied_items)
    interview_items = _sort_applied_positions(interview_items)
    stopped_items = _sort_applied_positions(stopped_items)

    relevant_cards = _build_job_cards(
        relevant_items, company_links=False, skill_buttons=False, hidden_control=False
    )
    not_relevant_cards = _build_job_cards(
        not_relevant_items,
        company_links=False,
        skill_buttons=False,
        hidden_control=False,
    )
    viewed_today_cards = _build_job_cards(
        viewed_today_items,
        company_links=False,
        skill_buttons=False,
        hidden_control=False,
    )
    applied_cards = _build_job_cards(
        applied_items,
        company_links=False,
        skill_buttons=False,
        card_panel="applied",
        hidden_control=False,
    )
    interview_cards = _build_job_cards(
        interview_items,
        company_links=False,
        skill_buttons=False,
        card_panel="interview",
        hidden_control=False,
    )
    stopped_cards = _build_job_cards(
        stopped_items,
        company_links=False,
        skill_buttons=False,
        card_panel="stopped",
        hidden_control=False,
    )

    template = jinja_env.get_template("place_dashboard.html")
    return template.render(
        place_label=place_label,
        safe_place_label=safe_place_label,
        place_label_js=place_label_js,
        place_id=place_id,
        aliases=alias_list,
        len_place_items=len(place_items),
        len_relevant_items=len(relevant_items),
        len_not_relevant_items=len(not_relevant_items),
        len_viewed_today_items=len(viewed_today_items),
        len_applied_items=len(applied_items),
        len_interview_items=len(interview_items),
        len_stopped_items=len(stopped_items),
        relevant_cards=relevant_cards,
        not_relevant_cards=not_relevant_cards,
        viewed_today_cards=viewed_today_cards,
        applied_cards=applied_cards,
        interview_cards=interview_cards,
        stopped_cards=stopped_cards,
        skills_table_html="",
        skills_cloud_status_html="",
        len_skills_items=0,
        companies_table_html="",
        len_companies_items=0,
        places_table_html="",
        len_places_items=0,
    )



def _report_html_mtime_http(report_dir: str) -> str:
    report_path = os.path.join(report_dir, "report.html")
    if not os.path.isfile(report_path):
        return ""
    return formatdate(os.path.getmtime(report_path), usegmt=True)


@router.post("/api/report/rebuild")
def api_report_rebuild(runtime: ServerRuntime = Depends(get_runtime)):
    runtime.queue_dashboard_rebuild(reason="manual rebuild")
    return {"ok": True, "queued": True}


@router.get("/api/report/status")
def api_report_status(runtime: ServerRuntime = Depends(get_runtime)):
    return {
        "ok": True,
        "idle": runtime.get_report_rebuild_idle(),
        "last_modified": _report_html_mtime_http(runtime.report_dir),
    }


@router.post("/api/inbox/sync")
def api_inbox_sync(runtime: ServerRuntime = Depends(get_runtime)):
    if runtime.trigger_inbox_sync is None:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "error": "inbox sync not available"},
        )
    result = runtime.trigger_inbox_sync()
    if not result.get("ok"):
        return JSONResponse(status_code=409, content=result)
    return {"ok": True, "started": True}


@router.get("/api/inbox/sync/status")
def api_inbox_sync_status(runtime: ServerRuntime = Depends(get_runtime)):
    if runtime.get_inbox_sync_status is None:
        return {
            "running": False,
            "stage_id": "",
            "stage_message": "",
            "status": "idle",
            "message": "",
            "reload_generation": 0,
        }
    return runtime.get_inbox_sync_status()


@router.post("/api/shutdown")
def api_shutdown(runtime: ServerRuntime = Depends(get_runtime)):
    if runtime.request_shutdown is None:
        return JSONResponse(
            status_code=503,
            content={"ok": False, "error": "shutdown not available"},
        )
    runtime.request_shutdown()
    return {"ok": True}


@router.get("/company.html")
def company_page(company: str = "", runtime: ServerRuntime = Depends(get_runtime)):
    company_name = company.strip()
    if not company_name:
        return HTMLResponse(
            status_code=400,
            content=(
                '<!doctype html><html lang="en"><head><meta charset="utf-8" />'
                "<title>Company Positions</title></head><body><p>Missing company name.</p>"
                '<p><a href="/report.html">Back to full report</a></p></body></html>'
            ),
        )

    ref = resolve_company(runtime.db_path, company_name)
    page_title = ref.display_name if ref.catalogued else company_name
    company_items = get_jobs_by_company(runtime.db_path, company_name, limit=0)
    since_iso = local_day_start_utc_iso()
    viewed_today_order = {
        int(row["id"]): idx
        for idx, row in enumerate(
            get_viewed_today_jobs(runtime.db_path, since_iso, limit=0)
        )
    }
    aliases = (
        get_company_alias_raws(runtime.db_path, ref.id) if ref.catalogued else []
    )
    html_content = _render_company_dashboard_html(
        page_title,
        company_items,
        viewed_today_order=viewed_today_order,
        company_id=ref.id if ref.catalogued else None,
        aliases=aliases,
    )
    return HTMLResponse(content=html_content)


@router.get("/place.html")
def place_page(place: str = "", runtime: ServerRuntime = Depends(get_runtime)):
    place_name = place.strip()
    if not place_name:
        return HTMLResponse(
            status_code=400,
            content=(
                '<!doctype html><html lang="en"><head><meta charset="utf-8" />'
                "<title>Place Positions</title></head><body><p>Missing place name.</p>"
                '<p><a href="/report.html">Back to full report</a></p></body></html>'
            ),
        )

    ref = resolve_place(runtime.db_path, place_name)
    page_title = ref.display_name if ref.catalogued else place_name
    place_items = get_jobs_by_place(runtime.db_path, place_name, limit=0)
    since_iso = local_day_start_utc_iso()
    viewed_today_order = {
        int(row["id"]): idx
        for idx, row in enumerate(
            get_viewed_today_jobs(runtime.db_path, since_iso, limit=0)
        )
    }
    aliases = (
        get_place_alias_raws(runtime.db_path, ref.id) if ref.catalogued else []
    )
    html_content = _render_place_dashboard_html(
        page_title,
        place_items,
        viewed_today_order=viewed_today_order,
        place_id=ref.id if ref.catalogued else None,
        aliases=aliases,
    )
    return HTMLResponse(content=html_content)
