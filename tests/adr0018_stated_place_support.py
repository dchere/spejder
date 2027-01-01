"""Shared helpers for ADR-0018 stated-place use-case tests.

Call existing ingest, enrichment, catalog, and dashboard surfaces. Missing
place-edit or resolution behavior fails as AssertionError, not import error.
"""

from __future__ import annotations

import os
from typing import Any
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.db.connection import _connect
from spejder.jobs.ingestion import ingest_docs_to_db
from spejder.server import create_app
from spejder.tests.adr0015_places_support import (
    insert_job,
    job_pipeline_state,
    merge_places,
    open_temp_db,
    place_id,
)
from spejder.workflows.job_text_enrichment import (
    _build_title_fields,
    _enrich_raw_text_with_position_page,
)

UNKNOWN_PLACE = "unknown"
PLACEHOLDER_GEOGRAPHY_NAMES = frozenset(
    {
        "",
        "n/a",
        "na",
        "none",
        "null",
        "not specified",
        "unspecified",
        "ukendt",
        "unknown location",
        "no location",
        "tbd",
    }
)


def ingest_email(
    db_path: str,
    *,
    html: str,
    text: str,
    link: str,
    title: str = "",
) -> None:
    ingest_docs_to_db(
        db_path,
        [
            {
                "html": html,
                "text": text,
                "title": title,
                "links": [link],
                "path": "alert.eml",
            }
        ],
    )


def job_id_for_link(db_path: str, link: str) -> int:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM jobs WHERE position_link=?", (link,))
        row = cur.fetchone()
        if row is None:
            raise AssertionError(f"ADR-0018: no job row for position_link={link!r}")
        return int(row[0])
    finally:
        conn.close()


def load_job_row(db_path: str, job_id: int) -> dict[str, Any]:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, source, company, title, COALESCE(title_english, ''),
                   COALESCE(place, ''), COALESCE(work_type, ''),
                   COALESCE(position_link, ''), COALESCE(raw_text, ''),
                   COALESCE(applied, 0)
            FROM jobs WHERE id=?
            """,
            (int(job_id),),
        )
        row = cur.fetchone()
        if row is None:
            raise AssertionError(f"ADR-0018: no job row for id={job_id}")
        return {
            "id": int(row[0]),
            "source": str(row[1] or ""),
            "company": str(row[2] or ""),
            "title": str(row[3] or ""),
            "title_english": str(row[4] or ""),
            "place": str(row[5] or ""),
            "work_type": str(row[6] or ""),
            "position_link": str(row[7] or ""),
            "raw_text": str(row[8] or ""),
            "applied": int(row[9] or 0),
        }
    finally:
        conn.close()


def stored_place(db_path: str, job_id: int) -> str:
    return str(job_pipeline_state(db_path, job_id)["place"] or "")


def shown_place(db_path: str, job_id: int) -> str:
    row = load_job_row(db_path, job_id)
    fields = _build_title_fields(db_path, row)
    return str(fields.get("place") or "")


def run_later_place_resolution(
    db_path: str, job_id: int, *, page_text: str = ""
) -> str:
    """Later stated / alias / unknown resolution after ingest left place empty."""
    row = load_job_row(db_path, job_id)
    with patch(
        "spejder.workflows.job_text_enrichment._get_position_page_context",
        return_value=page_text,
    ):
        _enrich_raw_text_with_position_page(db_path, row)
    return stored_place(db_path, job_id)


def seed_place_with_alias(db_path: str, display_name: str, alias: str) -> int:
    insert_job(
        db_path,
        f"https://example.com/seed-{display_name}-{alias}-display",
        place=display_name,
        title=f"Seed {display_name}",
    )
    if alias != display_name:
        insert_job(
            db_path,
            f"https://example.com/seed-{display_name}-{alias}-alias",
            place=alias,
            title=f"Seed {alias}",
        )
        merge_places(
            db_path,
            [place_id(db_path, display_name), place_id(db_path, alias)],
            display_name,
        )
    return place_id(db_path, display_name)


def novo_stated_doc(link: str, place: str, title: str = "Lead Engineer") -> dict:
    html = (
        f'<a href="{link}">{title} · Novo Nordisk · {place} (On-site)</a>'
    )
    text = f"{title} · Novo Nordisk · {place} (On-site)"
    return {"html": html, "text": text, "link": link, "title": title}


def demant_doc(link: str, anchor: str) -> dict:
    return {
        "html": f'<a href="{link}">{anchor}</a>',
        "text": anchor,
        "link": link,
        "title": "Demant",
    }


def jobindex_title_only_doc(link: str, role_title: str) -> dict:
    html = f"""
<table><tr><td>
  <a href="{link}">Acme A/S</a>
  <a href="{link}">{role_title}</a>
  <a href="https://example.com/company">Acme A/S</a>
  PUBLISHED: 10-06-2026
</td></tr></table>
"""
    return {
        "html": html,
        "text": role_title,
        "link": link,
        "title": "jobindex",
    }


def make_app_client(tmpdir: str, db_path: str) -> TestClient:
    report_dir = os.path.join(tmpdir, "outbox")
    os.makedirs(report_dir, exist_ok=True)
    profile_path = os.path.join(tmpdir, "profile.json")
    runtime_profile = AppConfig()
    runtime_profile.save(profile_path)
    app = create_app(
        db_path=db_path,
        profile_path=profile_path,
        runtime_profile=runtime_profile,
        model_path="",
        report_dir=report_dir,
        get_title_translation_llm=lambda: None,
        persist_runtime_profile=lambda: None,
        reload_runtime_profile=lambda: None,
        queue_dashboard_rebuild=MagicMock(),
        cli_verbose=False,
    )
    return TestClient(app)


def operator_confirm_place(client: TestClient, job_id: int, place_value: str) -> None:
    """Operator catalog-select or type-in confirm. Missing edit leaves stored place."""
    payloads = (
        {"job_id": job_id, "place": place_value},
        {"job_id": job_id, "value": place_value},
    )
    paths = (
        "/api/job/place",
        "/api/job/edit-place",
        "/api/place/edit",
        "/api/applied/place",
    )
    for path in paths:
        for payload in payloads:
            resp = client.post(path, json=payload)
            if resp.status_code not in (404, 405, 422):
                return
