"""Places tab HTML for the main dashboard."""

import html as html_lib
import json

_PLACE_ICON_SVG_ATTRS = (
    'xmlns="http://www.w3.org/2000/svg" width="14" height="14" viewBox="0 0 24 24" '
    'fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" '
    'stroke-linejoin="round" aria-hidden="true"'
)
_RENAME_PLACE_ICON_SVG = (
    f"<svg {_PLACE_ICON_SVG_ATTRS}>"
    '<path d="M12 20h9"/>'
    '<path d="M16.5 3.5a2.12 2.12 0 0 1 3 3L7 19l-4 1 1-4Z"/>'
    "</svg>"
)
_DELETE_PLACE_ICON_SVG = (
    f"<svg {_PLACE_ICON_SVG_ATTRS}>"
    '<path d="M3 6h18"/>'
    '<path d="M19 6v14c0 1-1 2-2 2H7c-1 0-2-1-2-2V6"/>'
    '<path d="M8 6V4c0-1 1-2 2-2h4c1 0 2 1 2 2v2"/>'
    "</svg>"
)
_EMPTY_ADDED_AT_SORT = "0000"


def _render_places_table_html(places_items: list[dict]) -> str:
    rows: list[str] = []
    for item in places_items:
        place_id = int(item.get("id") or 0)
        display_name = str(item.get("display_name") or "")
        created_at_raw = str(item.get("created_at") or "")
        job_count = int(item.get("job_count") or 0)
        not_viewed_count = int(item.get("not_viewed_count") or 0)
        relevant_count = int(item.get("relevant_count") or 0)
        not_relevant_count = int(item.get("not_relevant_count") or 0)
        applied_count = int(item.get("applied_count") or 0)
        interview_count = int(item.get("interview_count") or 0)
        stopped_count = int(item.get("stopped_count") or 0)
        alias_count = int(item.get("alias_count") or 0)
        unknown_row = display_name.strip().lower() == "unknown"
        promote = False if unknown_row else bool(item.get("promote"))
        promote_checked = "checked" if promote else ""
        promote_disabled = "disabled" if unknown_row else ""
        promote_sort = "1" if promote else "0"
        avoid = False if unknown_row else bool(item.get("avoid"))
        avoid_checked = "checked" if avoid else ""
        avoid_disabled = "disabled" if unknown_row else ""
        avoid_sort = "1" if avoid else "0"
        safe_name = html_lib.escape(display_name)
        name_js = html_lib.escape(json.dumps(display_name), quote=True)
        if created_at_raw:
            added_display = html_lib.escape(created_at_raw[:10])
            added_title = html_lib.escape(f"Catalog row created: {created_at_raw}")
            sort_added_at = html_lib.escape(created_at_raw, quote=True)
        else:
            added_display = "—"
            added_title = html_lib.escape("Catalog row has no created_at")
            sort_added_at = _EMPTY_ADDED_AT_SORT
        rows.append(
            f"""
            <tr data-place-id="{place_id}"
                data-display-name="{html_lib.escape(display_name, quote=True)}"
                data-job-count="{job_count}"
                data-sort-name="{html_lib.escape(display_name, quote=True)}"
                data-sort-promote="{promote_sort}"
                data-sort-avoid="{avoid_sort}"
                data-sort-added-at="{sort_added_at}"
                data-sort-job-count="{job_count}"
                data-sort-not-viewed="{not_viewed_count}"
                data-sort-relevant="{relevant_count}"
                data-sort-not-relevant="{not_relevant_count}"
                data-sort-applied="{applied_count}"
                data-sort-interview="{interview_count}"
                data-sort-stopped="{stopped_count}"
                data-sort-alias-count="{alias_count}">
                <td><input type="checkbox" class="place-row-select" aria-label="Select place" onchange="updatePlacesBulkBar()" /></td>
                <td><input type="checkbox" class="place-promote-checkbox" {promote_checked} {promote_disabled} aria-label="Promote place" onchange="setPlacePromote({place_id}, this.checked, this)" /></td>
                <td><input type="checkbox" class="place-avoid-checkbox" {avoid_checked} {avoid_disabled} aria-label="Avoid place" onchange="setPlaceAvoid({place_id}, this.checked, this)" /></td>
                <td class="places-action"><button type="button" class="rename-place-btn" onclick="renamePlaceRow({place_id}, {name_js}, this)" title="Rename place" aria-label="Rename place">{_RENAME_PLACE_ICON_SVG}</button><button type="button" class="delete-place-btn" onclick="deletePlaceRow({place_id}, {name_js}, {job_count}, this)" title="Delete place" aria-label="Delete place">{_DELETE_PLACE_ICON_SVG}</button></td>
                <td><button type="button" class="pseudo-link place-name-link" onclick="openPlacePage({name_js})">{safe_name}</button></td>
                <td title="{added_title}">{added_display}</td>
                <td>{job_count}</td>
                <td>{not_viewed_count}</td>
                <td>{relevant_count}</td>
                <td>{not_relevant_count}</td>
                <td>{applied_count}</td>
                <td>{interview_count}</td>
                <td>{stopped_count}</td>
                <td>{alias_count}</td>
            </tr>
            """.strip()
        )

    if not rows:
        return '<p class="empty">No places found.</p>'

    return (
        """
        <table class="places-table" id="places-table">
            <thead>
                <tr>
                    <th title="Select places for Merge or Delete."><input type="checkbox" id="places-select-all" aria-label="Select all places" onchange="toggleSelectAllPlaces(this.checked)" /></th>
                    <th class="places-sortable" data-sort-key="promote" title="Promote this place for the applied-company relevance bonus. Manual toggle sets user-touched. Click to sort.">Promote<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="avoid" title="Avoid this place: auto-view membership jobs on ingest. Toggle asks Yes (bulk viewed) / No (flag only) / Cancel. Independent of Promote. Click to sort.">Avoid<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-action" title="Rename place display name. Delete place and all membership jobs.">Action</th>
                    <th class="places-sortable places-sort-active" data-sort-key="name" aria-sort="ascending" title="Catalog display name. Click to open the place page. Click header to sort.">Place<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="added_at" title="When the catalog row was created (places.created_at). Click to sort.">Added<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="job_count" title="Jobs whose place key matches any alias of this catalog row (all stages; soft-hidden included). Click to sort.">Jobs<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="not_viewed" title="Membership jobs with viewed=0 (all stages; soft-hidden included). Click to sort.">Not viewed<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="relevant" title="Non-applied jobs with category Relevant (soft-hidden included). Click to sort.">Relevant<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="not_relevant" title="Non-applied jobs with category Not relevant (soft-hidden included). Click to sort.">Not relevant<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="applied" title="Applied jobs not on interview or stopped (soft-hidden included). Click to sort.">Applied<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="interview" title="Applied jobs on interview (soft-hidden included). Click to sort.">Interview<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="stopped" title="Applied jobs with interview stopped (soft-hidden included). Click to sort.">Stopped<span class="places-sort-indicator" aria-hidden="true"></span></th>
                    <th class="places-sortable" data-sort-key="alias_count" title="Number of alias strings (including display name). Click to sort.">Aliases<span class="places-sort-indicator" aria-hidden="true"></span></th>
                </tr>
            </thead>
            <tbody>
        """
        + "".join(rows)
        + """
            </tbody>
        </table>
        """
    )
