"""Job-card place line, including place-only edit when stored place is unknown."""

from __future__ import annotations

import html as html_lib


def render_job_place_line(place: str, job_id: int, *, editable: bool = True) -> str:
    """Shown place matches stored place; unknown jobs get place-only edit."""
    shown = str(place or "").strip()
    if not shown:
        return ""
    escaped = html_lib.escape(shown)
    if editable and job_id > 0 and shown.lower() == "unknown":
        return (
            f"<p><strong>Place:</strong> {escaped} "
            f'<button type="button" class="edit-place-btn" '
            f'onclick="openJobPlaceEdit({int(job_id)}, this)">Edit place</button></p>'
        )
    return f"<p><strong>Place:</strong> {escaped}</p>"
