"""Job card HTML builders for dashboards and reports."""

import html as html_lib
import os
from datetime import datetime
from typing import Any, Optional

from spejder.core import MANUAL_APPLIED_RAW_MARKER
from spejder.extractors.skill_extractor import _normalize_skill_name

from .dashboard_templates import jinja_env

# Corner overlay class names and tooltip titles (shared with dashboard_card_corners.css).
RELEVANCE_SCORE_CLASS = "relevance-score"
APPLIED_DATE_CLASS = "applied-date"
RELEVANCE_SCORE_TITLE = "Relevance score"
APPLIED_DATE_TITLE = "Applied date"

_COVER_LETTER_FIELD = "cover_letter"
_MANUAL_DESCRIPTION_FIELD = "manual_description"


def _position_tile_field_save_enabled(textarea: str, baseline: str) -> bool:
    """ADR-0005: Save on when non-empty and differs from last saved/loaded baseline."""
    current = str(textarea or "")
    return bool(current.strip()) and current != str(baseline or "")


def new_position_tile_save_session(
    *,
    cover_letter_baseline: str = "",
    manual_description_baseline: str = "",
) -> dict[str, str]:
    """In-memory baselines for one position tile (cover letter + manual description)."""
    return {
        "cover_letter_baseline": str(cover_letter_baseline or ""),
        "manual_description_baseline": str(manual_description_baseline or ""),
    }


def position_tile_save(session: dict[str, str], field: str, text: str) -> None:
    """Successful Save: set that field's session baseline to the saved text."""
    if field == _COVER_LETTER_FIELD:
        session["cover_letter_baseline"] = str(text or "")
        return
    if field == _MANUAL_DESCRIPTION_FIELD:
        session["manual_description_baseline"] = str(text or "")
        return
    raise ValueError(
        f"position_tile_save field must be '{_COVER_LETTER_FIELD}' or "
        f"'{_MANUAL_DESCRIPTION_FIELD}', got {field!r}"
    )


def position_tile_save_chrome(
    session: dict[str, str],
    *,
    cover_letter_textarea: str,
    manual_description_textarea: str,
) -> dict[str, Any]:
    """Per-field Save enable + baseline from session (Portrait-style dirty/empty chrome)."""
    cover_baseline = session.get("cover_letter_baseline", "")
    manual_baseline = session.get("manual_description_baseline", "")
    return {
        "cover_letter": {
            "save_enabled": _position_tile_field_save_enabled(
                cover_letter_textarea, cover_baseline
            ),
            "baseline": cover_baseline,
        },
        "manual_description": {
            "save_enabled": _position_tile_field_save_enabled(
                manual_description_textarea, manual_baseline
            ),
            "baseline": manual_baseline,
        },
    }


def _save_disabled_attr(textarea: str, baseline: str) -> str:
    return "" if _position_tile_field_save_enabled(textarea, baseline) else " disabled"


def _format_applied_date(applied_at: str) -> str:
    s = str(applied_at or "").strip()
    if not s:
        return ""
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00")).date().isoformat()
    except ValueError:
        if "T" in s:
            return s.split("T", 1)[0]
        if " " in s:
            return s.split(" ", 1)[0]
        return s[:10] if len(s) >= 10 else s


def _render_html_from_items(items, out_html: str, title: str):
    import spejder.workflows

    os.makedirs(os.path.dirname(os.path.abspath(out_html)), exist_ok=True)

    cards = []
    for item in items:
        source = html_lib.escape(str(item.get("source", "Unknown")))
        company = html_lib.escape(str(item.get("company", "")))
        role = html_lib.escape(str(item.get("title", "")))
        title_english_html = spejder.workflows._render_title_english_line(item)
        place = html_lib.escape(str(item.get("place", "")))
        work_type = html_lib.escape(str(item.get("work_type", "Unknown")))
        description = html_lib.escape(str(item.get("description", "")))
        skills_text = str(item.get("skills", ""))
        skills_items = [html_lib.escape(s.strip()) for s in skills_text.split(",") if s.strip()]
        skills_html = "".join([f'<span class="skill-tag">{skill}</span>' for skill in skills_items])
        link = str(item.get("position_link", ""))
        safe_link = html_lib.escape(link, quote=True)
        is_easy_apply = spejder.workflows._is_easy_apply_item(item)
        easy_apply_badge = (
            '<span class="easy-apply-badge" title="LinkedIn Easy Apply detected">Easy Apply</span>'
            if is_easy_apply
            else ""
        )
        card_class = "card easy-apply-card" if is_easy_apply else "card"

        place_line = f"<p><strong>Place:</strong> {place}</p>" if place else ""
        cards.append(
            f"""
            <article class="{card_class}">
                            <p><strong>Title:</strong> <a href="{safe_link}" target="_blank" rel="noopener noreferrer">{role}</a> {easy_apply_badge}</p>
                            {title_english_html}
                            <p><strong>Source:</strong> {source}</p>
                            <p><strong>Company:</strong> {company}</p>
                            {place_line}
                            <p><strong>Type:</strong> {work_type}</p>
                            <p><strong>Description:</strong> {description}</p>
                            <p><strong>Skills:</strong> <span class="skill-tags">{skills_html or '<span class="skills-empty">No skills extracted</span>'}</span></p>
            </article>
            """.strip()
        )

    template = jinja_env.get_template("report.html")
    content = template.render(
        title=html_lib.escape(title),
        items_len=len(items),
        cards_html="".join(cards) if cards else "<p>No records found.</p>",
    )

    with open(out_html, "w", encoding="utf-8") as f:
        f.write(content)

    print(f"Wrote HTML report: {out_html} (items={len(items)})")


def _build_job_cards(
    items,
    company_links: bool = True,
    skill_buttons: bool = True,
    card_panel: Optional[str] = None,
    hidden_control: bool = True,
):
    import spejder.workflows

    cards = []
    for item in items:
        job_id = int(item.get("id", 0) or 0)
        source = html_lib.escape(str(item.get("source", "Unknown")))
        raw_company = str(item.get("company", ""))
        company = html_lib.escape(raw_company)
        if raw_company.strip() and company_links:
            company_html = (
                f'<button type="button" class="pseudo-link company-link" '
                f'data-company-name="{html_lib.escape(raw_company, quote=True)}" '
                'onclick="openCompanyPage(this.dataset.companyName)">'
                f"{company}</button>"
            )
        else:
            company_html = company
        role = html_lib.escape(str(item.get("title", "")))
        title_english_html = spejder.workflows._render_title_english_line(item)
        place = html_lib.escape(str(item.get("place", "")))
        work_type = html_lib.escape(str(item.get("work_type", "Unknown")))
        description = html_lib.escape(str(item.get("description", "")))
        skills_text = str(item.get("skills", ""))
        skill_tags = []
        for raw_skill in [s.strip() for s in skills_text.split(",") if s.strip()]:
            skill_label = html_lib.escape(raw_skill)
            if skill_buttons:
                skill_key = html_lib.escape(_normalize_skill_name(raw_skill), quote=True)
                if not skill_key:
                    continue
                skill_tags.append(
                    f'<button type="button" class="skill-tag skill-tag-btn" data-skill-key="{skill_key}" onclick="openSkillsForSkill(this.dataset.skillKey)">{skill_label}</button>'
                )
            else:
                skill_tags.append(f'<span class="skill-tag">{skill_label}</span>')
        skills_html = "".join(skill_tags)
        relevance_score = float(item.get("relevance_score", 0) or 0)
        link = str(item.get("position_link", ""))
        safe_link = html_lib.escape(link, quote=True)
        is_easy_apply = spejder.workflows._is_easy_apply_item(item)
        easy_apply_badge = (
            '<span class="easy-apply-badge" title="LinkedIn Easy Apply detected">Easy Apply</span>'
            if is_easy_apply
            else ""
        )
        card_class = "card easy-apply-card" if is_easy_apply else "card"
        is_applied = int(item.get("applied", 0) or 0) == 1
        on_interview = int(item.get("on_interview", 0) or 0) == 1
        interview_stopped = int(item.get("interview_stopped", 0) or 0) == 1
        raw_company_feedback = str(item.get("company_feedback", "") or "").strip()
        company_feedback = html_lib.escape(raw_company_feedback)
        company_feedback_attr = (
            f' data-company-feedback="{html_lib.escape(raw_company_feedback, quote=True)}"'
            if raw_company_feedback
            else ""
        )
        has_manual_applied_text = MANUAL_APPLIED_RAW_MARKER in str(item.get("raw_text", ""))
        manual_status = (
            '<span class="manual-status done">Manual full text: added</span>'
            if has_manual_applied_text
            else '<span class="manual-status todo">Manual full text: not added</span>'
        )
        # ADR-0005: SSR Save disabled when empty or equals loaded baseline.
        raw_append_disabled = _save_disabled_attr("", "")
        manual_controls = (
            f"""
            <div class="applied-manual-input">
                <p><strong>Add full applied description to raw text</strong></p>
                <textarea class="raw-append-input" data-save-baseline="" placeholder="Paste full job description here..."></textarea>
                <div><button type="button" class="raw-append-btn" onclick="appendAppliedRawText({job_id}, this)"{raw_append_disabled}>Append to raw text</button></div>
            </div>
            """.strip()
            if is_applied and not has_manual_applied_text
            else ""
        )
        cover_letter_body = str(item.get("cover_letter", "") or "")
        cover_letter_saved = bool(cover_letter_body.strip())
        cover_letter_requested = int(item.get("cover_letter_requested", 0) or 0) == 1
        cover_letter_controls = ""
        if is_applied:
            if cover_letter_saved:
                # Editable after first save (ADR-0003 S7): textarea + Save bumps job last-mod.
                # ADR-0005: baseline = loaded body; Save disabled while unchanged.
                escaped_body = html_lib.escape(cover_letter_body)
                baseline_attr = html_lib.escape(cover_letter_body, quote=True)
                cover_save_disabled = _save_disabled_attr(cover_letter_body, cover_letter_body)
                cover_letter_controls = f"""
                <div class="cover-letter-section">
                <label class="cover-letter-wrap"><input type="checkbox" checked disabled /> Cover letter</label>
                <div class="applied-manual-input cover-letter-input">
                    <textarea class="cover-letter-text" data-save-baseline="{baseline_attr}" placeholder="Paste cover letter here...">{escaped_body}</textarea>
                    <div><button type="button" class="cover-letter-btn" onclick="saveCoverLetter({job_id}, this)"{cover_save_disabled}>Save</button></div>
                </div>
                </div>
                """.strip()
            else:
                cover_letter_input = ""
                if cover_letter_requested:
                    cover_save_disabled = _save_disabled_attr("", "")
                    cover_letter_input = f"""
                    <div class="applied-manual-input cover-letter-input">
                        <textarea class="cover-letter-text" data-save-baseline="" placeholder="Paste cover letter here..."></textarea>
                        <div><button type="button" class="cover-letter-btn" onclick="saveCoverLetter({job_id}, this)"{cover_save_disabled}>Save</button></div>
                    </div>
                    """.strip()
                checked_attr = "checked" if cover_letter_requested else ""
                cover_letter_controls = f"""
                <div class="cover-letter-section">
                <label class="cover-letter-wrap"><input type="checkbox" {checked_attr} onchange="setCoverLetterRequested({job_id}, this.checked, this)"/> Cover letter</label>
                {cover_letter_input}
                </div>
                """.strip()
        interview_controls = ""
        if card_panel in ("applied", "interview", "stopped") or is_applied:
            interview_controls = f"""
                    <label class="interview-wrap"><input type="checkbox" {"checked" if on_interview else ""} onchange="setOnInterview({job_id}, this.checked, this)"/> On interview</label>
                    <label class="stopped-wrap"><input type="checkbox" {"checked" if interview_stopped else ""} onchange="setInterviewStopped({job_id}, this.checked, this)"/> Stopped</label>
            """.strip()
        feedback_controls = ""
        if card_panel == "stopped":
            feedback_controls = f"""
            <div class="company-feedback-input">
                <p><strong>Company feedback</strong></p>
                <textarea class="company-feedback-text" placeholder="Notes from the company...">{company_feedback}</textarea>
                <div><button type="button" class="company-feedback-btn" onclick="saveCompanyFeedback({job_id}, this)">Save feedback</button></div>
            </div>
            """.strip()

        place_line = f"<p><strong>Place:</strong> {place}</p>" if place else ""
        applied_date_span = ""
        if card_panel in ("applied", "interview", "stopped") or is_applied:
            applied_date = _format_applied_date(str(item.get("applied_at", "") or ""))
            if applied_date:
                applied_date_span = (
                    f'<span class="{APPLIED_DATE_CLASS}" title="{APPLIED_DATE_TITLE}">Applied: '
                    f"{html_lib.escape(applied_date)}</span>"
                )
        if applied_date_span:
            card_class = f"{card_class} has-applied-date"
        cards.append(
            f"""
            <article class="{card_class}" data-job-id="{job_id}"{company_feedback_attr}>
                <span class="{RELEVANCE_SCORE_CLASS}" title="{RELEVANCE_SCORE_TITLE}">{relevance_score:.2f}</span>
                <p><strong>Title:</strong> <a href="{safe_link}" target="_blank" rel="noopener noreferrer">{role}</a> {easy_apply_badge}</p>
                {title_english_html}
                <p><strong>Source:</strong> {source}</p>
                <p><strong>Company:</strong> {company_html}</p>
                {place_line}
                <p><strong>Type:</strong> {work_type}</p>
                <p><strong>Description:</strong> {description}</p>
                {manual_status if is_applied else ""}
                {manual_controls}
                {cover_letter_controls}
                {feedback_controls}
                <p><strong>Skills:</strong> <span class="skill-tags">{skills_html or '<span class="skills-empty">No skills extracted</span>'}</span></p>
                {applied_date_span}
                <div class="feedback">
                    <label class="relevant-wrap"><input type="checkbox" {"checked" if str(item.get("category", "")).strip().lower() == "relevant" else ""} onchange="setRelevant({job_id}, this.checked, this)"/> Relevant</label>
                    <label class="viewed-wrap"><input type="checkbox" {"checked" if int(item.get("viewed", 0) or 0) == 1 else ""} onchange="setViewed({job_id}, this.checked, this)"/> Viewed</label>
                    <label class="applied-wrap"><input type="checkbox" {"checked" if int(item.get("applied", 0) or 0) == 1 else ""} onchange="setApplied({job_id}, this.checked, this)"/> Applied</label>
                    {f'<label class="hidden-wrap"><input type="checkbox" {"checked" if int(item.get("hidden", 0) or 0) == 1 else ""} onchange="setHidden({job_id}, this.checked, this)"/> Hidden</label>' if hidden_control else ""}
                    {interview_controls}
                    <span class="feedback-status"></span>
                    <span class="feedback-actions">
                        <button type="button" class="clean-skills-btn" onclick="cleanJobSkills({job_id}, this)">Clean skills</button>
                        <button type="button" class="delete-job-btn" onclick="deleteJob({job_id}, this)">Delete</button>
                    </span>
                </div>
            </article>
            """.strip()
        )
    return "".join(cards)
