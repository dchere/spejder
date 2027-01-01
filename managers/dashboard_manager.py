"""
Dashboard and Reporting views renderer module for creating static HTML reports.
"""

import html as html_lib
import json
import os
from email.utils import formatdate
from typing import Optional

from spejder.config import AppConfig
from spejder.db.companies import company_alias_key
from spejder.extractors.skill_extractor.ui import SKILLS_EMPTY_ADDED_AT_SORT

from .dashboard_cards import _build_job_cards, _render_html_from_items
from .dashboard_companies_table import _render_companies_table_html
from .dashboard_places_table import _render_places_table_html
from .dashboard_skills_table import (
    _render_skills_cloud_status_html,
    _render_skills_table_html,
)
from .dashboard_sorting import (
    _sort_applied_positions,
    _sort_positions_unviewed_then_score,
    slice_triage_by_non_hidden_limit,
)
from .dashboard_templates import jinja_env

__all__ = [
    "_render_html_from_items",
    "_build_job_cards",
    "_render_company_dashboard_html",
    "_render_html_dashboard",
]

# Fixed-width placeholder (29 chars, same as HTTP-date) replaced after write.
_SPEJDER_REPORT_MTIME_PLACEHOLDER = "_____SPEJDER_REPORT_MTIME_P__"


def _filter_company_page_aliases(
    company_label: str, aliases: Optional[list[str]]
) -> list[str]:
    """Drop blank and display_name key-matches; H1 already shows the display name."""
    display_key = company_alias_key(company_label)
    out: list[str] = []
    for raw in aliases or []:
        text = str(raw or "").strip()
        if not text:
            continue
        if company_alias_key(text) == display_key:
            continue
        out.append(text)
    return out


def _render_company_dashboard_html(
    company_name: str,
    company_items: list[dict],
    viewed_today_order: Optional[dict[int, int]] = None,
    company_id: Optional[int] = None,
    aliases: Optional[list[str]] = None,
) -> str:
    company_label = (company_name or "").strip() or "Unknown company"
    safe_company_label = html_lib.escape(company_label)
    company_label_js = html_lib.escape(json.dumps(company_label), quote=True)
    alias_list = _filter_company_page_aliases(company_label, aliases)
    order = viewed_today_order or {}
    viewed_today_ids = set(order.keys())
    applied_items = [
        item
        for item in company_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("on_interview", 0) or 0) == 0
        and int(item.get("interview_stopped", 0) or 0) == 0
    ]
    interview_items = [
        item
        for item in company_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("on_interview", 0) or 0) == 1
    ]
    stopped_items = [
        item
        for item in company_items
        if int(item.get("applied", 0) or 0) == 1
        and int(item.get("interview_stopped", 0) or 0) == 1
    ]
    viewed_today_items = [
        item
        for item in company_items
        if int(item.get("id", 0) or 0) in viewed_today_ids
        and int(item.get("applied", 0) or 0) == 0
    ]
    viewed_today_items.sort(
        key=lambda item: order.get(int(item.get("id", 0) or 0), 10**9)
    )
    relevant_items = [
        item
        for item in company_items
        if int(item.get("id", 0) or 0) not in viewed_today_ids
        and str(item.get("category", "")).strip().lower() == "relevant"
        and int(item.get("applied", 0) or 0) != 1
    ]
    not_relevant_items = [
        item
        for item in company_items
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

    template = jinja_env.get_template("company_dashboard.html")
    return template.render(
        company_label=company_label,
        safe_company_label=safe_company_label,
        company_label_js=company_label_js,
        company_id=company_id,
        aliases=alias_list,
        len_company_items=len(company_items),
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
        skills_table_html=locals().get("skills_table_html", ""),
        skills_cloud_status_html="",
        len_skills_items=0,
        companies_table_html="",
        len_companies_items=0,
        places_table_html="",
        len_places_items=0,
    )


def _render_html_dashboard(
    relevant_items,
    not_relevant_items,
    applied_items,
    out_html: str,
    title: str,
    viewed_total: int = 0,
    skills_items: Optional[list[dict]] = None,
    companies_items: Optional[list[dict]] = None,
    places_items: Optional[list[dict]] = None,
    report_max_relevant_positions: int = 7,
    report_max_not_relevant_positions: int = 7,
    relevant_total_count: Optional[int] = None,
    not_relevant_total_count: Optional[int] = None,
    interview_items: Optional[list[dict]] = None,
    stopped_items: Optional[list[dict]] = None,
    viewed_today_items: Optional[list[dict]] = None,
    runtime_profile: Optional[AppConfig] = None,
    db_path: Optional[str] = None,
):
    os.makedirs(os.path.dirname(os.path.abspath(out_html)), exist_ok=True)
    relevant_items = _sort_positions_unviewed_then_score(relevant_items)
    not_relevant_items = _sort_positions_unviewed_then_score(not_relevant_items)
    applied_items = _sort_applied_positions(applied_items)
    interview_items = _sort_applied_positions(interview_items or [])
    stopped_items = _sort_applied_positions(stopped_items or [])
    # Preserve DB updated_at DESC from get_viewed_today_jobs / build helper.
    viewed_today_items = list(viewed_today_items or [])

    if relevant_total_count is None:
        relevant_total_count = len(relevant_items)
    if not_relevant_total_count is None:
        not_relevant_total_count = len(not_relevant_items)
    relevant_items = slice_triage_by_non_hidden_limit(
        relevant_items, report_max_relevant_positions
    )
    not_relevant_items = slice_triage_by_non_hidden_limit(
        not_relevant_items, report_max_not_relevant_positions
    )
    # N is the category total (incl. soft-hidden). Never show a denominator below
    # the cards actually embedded (guards stale callers that still pass non-hidden-only N).
    relevant_total_count = max(int(relevant_total_count or 0), len(relevant_items))
    not_relevant_total_count = max(
        int(not_relevant_total_count or 0), len(not_relevant_items)
    )
    # SSR Relevant split form when k>0 (default Show hidden off / active tab).
    relevant_soft_k = sum(
        1 for item in relevant_items if int(item.get("hidden", 0) or 0) == 1
    )
    relevant_visible_n = len(relevant_items) - relevant_soft_k
    applied_items = list(applied_items)
    interview_items = list(interview_items)
    stopped_items = list(stopped_items)

    relevant_cards = _build_job_cards(relevant_items)
    not_relevant_cards = _build_job_cards(not_relevant_items)
    viewed_today_cards = _build_job_cards(viewed_today_items)
    applied_cards = _build_job_cards(applied_items, card_panel="applied")
    interview_cards = _build_job_cards(interview_items, card_panel="interview")
    stopped_cards = _build_job_cards(stopped_items, card_panel="stopped")
    skills_items = skills_items or []
    skills_table_html = _render_skills_table_html(skills_items)
    skills_cloud_status_html = ""
    if runtime_profile is not None and db_path:
        from spejder.extractors.skill_extractor.bad_cloud import bad_cloud_status

        skills_cloud_status_html = _render_skills_cloud_status_html(
            bad_cloud_status(db_path, runtime_profile)
        )
    if companies_items is None and db_path:
        from spejder.db.companies import list_company_catalog_rows

        companies_items = list_company_catalog_rows(db_path)
    companies_items = companies_items or []
    companies_table_html = _render_companies_table_html(companies_items)
    if places_items is None and db_path:
        from spejder.db.places import list_place_catalog_rows

        places_items = list_place_catalog_rows(db_path)
    places_items = places_items or []
    places_table_html = _render_places_table_html(places_items)

    from spejder.workflows.bootstrap_blocks import (
        chrome_state,
        configured_voice_languages,
        display_block_text,
        load_block_text,
    )
    from spejder.workflows.user_portrait import (
        embed_portrait_for_textarea,
        load_portrait,
        portrait_file_path,
    )

    portrait_text = ""
    bootstrap_blocks = []
    if runtime_profile is not None:
        portrait_text = load_portrait(portrait_file_path(runtime_profile))
        block_specs = [
            ("portrait", "Self-introduction"),
            ("reflection", "Reflection"),
        ]
        for lang in configured_voice_languages(runtime_profile):
            label = "English" if lang == "en" else lang
            block_specs.append((f"voice:{lang}", f"Voice ({label})"))
        for block_id, block_title in block_specs:
            # Empty voice → canonical sorry placeholder on page open (S5); file stays empty.
            # Use block_title — do not shadow the dashboard page `title` parameter.
            text = display_block_text(block_id, runtime_profile)
            chrome = chrome_state(block_id, runtime_profile, textarea=text)
            if (
                block_id.startswith("voice:")
                and not load_block_text(block_id, runtime_profile).strip()
            ):
                chrome["save_enabled"] = False
            bootstrap_blocks.append(
                {
                    "id": block_id,
                    "title": block_title,
                    "text": embed_portrait_for_textarea(text),
                    "update_enabled": bool(chrome.get("update_enabled")),
                    "update_hint": chrome.get("update_hint") or "",
                    "save_enabled": bool(chrome.get("save_enabled")),
                }
            )
    textarea_portrait_text = embed_portrait_for_textarea(portrait_text)

    # Skills sync-from-CV chrome from Profile readiness flags only (ADR-0011).
    sync_from_cv_enabled = False
    sync_from_cv_hint = ""
    if runtime_profile is not None:
        from spejder.managers.profile_editor import (
            profile_path_readiness,
            skills_sync_from_cv_chrome,
        )

        _sync_chrome = skills_sync_from_cv_chrome(
            profile_path_readiness(runtime_profile)
        )
        sync_from_cv_enabled = bool(_sync_chrome.get("enabled"))
        sync_from_cv_hint = html_lib.escape(str(_sync_chrome.get("hint") or ""))

    template = jinja_env.get_template("dashboard.html")
    content = template.render(
        title=html_lib.escape(title),
        relevant_total_count=relevant_total_count,
        not_relevant_total_count=not_relevant_total_count,
        viewed_total=viewed_total,
        len_relevant_items=len(relevant_items),
        len_not_relevant_items=len(not_relevant_items),
        relevant_visible_n=relevant_visible_n,
        relevant_soft_k=relevant_soft_k,
        len_viewed_today_items=len(viewed_today_items),
        len_applied_items=len(applied_items),
        len_interview_items=len(interview_items),
        len_stopped_items=len(stopped_items),
        len_skills_items=len(skills_items) if skills_items else 0,
        len_companies_items=len(companies_items) if companies_items else 0,
        len_places_items=len(places_items) if places_items else 0,
        relevant_cards=relevant_cards,
        not_relevant_cards=not_relevant_cards,
        viewed_today_cards=viewed_today_cards,
        applied_cards=applied_cards,
        interview_cards=interview_cards,
        stopped_cards=stopped_cards,
        skills_cloud_status_html=skills_cloud_status_html,
        skills_table_html=skills_table_html,
        companies_table_html=companies_table_html,
        places_table_html=places_table_html,
        skills_empty_added_at_sort=SKILLS_EMPTY_ADDED_AT_SORT,
        sync_from_cv_enabled=sync_from_cv_enabled,
        sync_from_cv_hint=sync_from_cv_hint,
        portrait_text=textarea_portrait_text,
        has_portrait=bool(portrait_text.strip()),
        bootstrap_blocks=bootstrap_blocks,
        report_mtime=_SPEJDER_REPORT_MTIME_PLACEHOLDER,
    )

    with open(out_html, "w", encoding="utf-8") as f:
        f.write(content)

    mtime = os.path.getmtime(out_html)
    mtime_str = formatdate(mtime, usegmt=True)
    with open(out_html, "r+", encoding="utf-8") as f:
        patched = f.read().replace(_SPEJDER_REPORT_MTIME_PLACEHOLDER, mtime_str, 1)
        if _SPEJDER_REPORT_MTIME_PLACEHOLDER in patched:
            raise RuntimeError("report mtime placeholder was not replaced in dashboard HTML")
        f.seek(0)
        f.write(patched)
        f.truncate()
    os.utime(out_html, (mtime, mtime))

    print(
        f"Wrote HTML dashboard: {out_html} "
        f"(relevant={len(relevant_items)}, not_relevant={len(not_relevant_items)}, "
        f"viewed_today={len(viewed_today_items)}, "
        f"applied={len(applied_items)}, interview={len(interview_items)}, "
        f"stopped={len(stopped_items)}, "
        f"viewed={int(viewed_total)})"
    )
