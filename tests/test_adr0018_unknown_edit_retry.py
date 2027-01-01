"""ADR-0018 use-case tests: unknown + place edit (S4), Applied retry (S7)."""

from __future__ import annotations

import tempfile
import unittest
from unittest.mock import patch

from spejder.db import set_job_applied
from spejder.tests.adr0015_places_support import insert_job, open_temp_db
from spejder.tests.adr0018_stated_place_support import (
    demant_doc,
    ingest_email,
    job_id_for_link,
    load_job_row,
    make_app_client,
    operator_confirm_place,
    run_later_place_resolution,
    seed_place_with_alias,
    shown_place,
    stored_place,
)


class Adr0018S4UnknownAndPlaceEditTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)
        self.client = make_app_client(self._tmpdir.name, self.db_path)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s4_success_both_miss_stores_and_shows_unknown(self):
        """ADR-0018 S4 Success: stated path and alias fallback both miss after resolution.

        Then: the job's stored place is unknown; shown place is unknown.
        """
        link = "https://careers.demant.com/job/aarhus/s4-miss"
        ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
        job_id = job_id_for_link(self.db_path, link)
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="Join our growing product team. No office list is stated.",
        )
        self.assertEqual(
            stored,
            "unknown",
            msg=f"ADR-0018 S4 Success: stored place is unknown; got {stored!r}",
        )
        self.assertEqual(
            shown_place(self.db_path, job_id),
            "unknown",
            msg="ADR-0018 S4 Success: shown place is unknown",
        )

    def test_adr0018_s4_success_edit_confirm_uses_agreed_display_name(self):
        """ADR-0018 S4 Success (edit): operator confirms place by catalog select or typing.

        Then: stored place is the chosen place; shown place matches stored place;
        when a catalog agreed display name is set, shown and stored use that name.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        job_id = insert_job(
            self.db_path,
            "https://example.com/s4-edit",
            place="unknown",
            title="Unknown Role",
            company="Edit Co",
        )
        operator_confirm_place(self.client, job_id, "Tilst")
        stored = stored_place(self.db_path, job_id)
        shown = shown_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Aarhus",
            msg=(
                "ADR-0018 S4 Success (edit): stored place is the chosen place; "
                "when a catalog agreed display name is set, stored uses that name; "
                f"got {stored!r}"
            ),
        )
        self.assertEqual(
            shown,
            stored,
            msg="ADR-0018 S4 Success (edit): shown place matches stored place",
        )
        self.assertEqual(
            shown,
            "Aarhus",
            msg=(
                "ADR-0018 S4 Success (edit): shown uses the catalog agreed display name"
            ),
        )

    def test_adr0018_s4_failure_type_in_uncatalogued_town_is_place_only(self):
        """ADR-0018 S4 Failure that matters: operator types a town never in the catalog.

        Then: stored place is the typed place; shown place matches stored place;
        companies and title are not part of this edit.
        """
        job_id = insert_job(
            self.db_path,
            "https://example.com/s4-typein",
            place="unknown",
            title="Keep Title",
            company="Keep Company",
        )
        before = load_job_row(self.db_path, job_id)
        self.assertEqual(
            stored_place(self.db_path, job_id),
            "unknown",
            msg="ADR-0018 S4 Failure that matters: before confirm, stored place is unknown",
        )
        operator_confirm_place(self.client, job_id, "Tilst")
        after = load_job_row(self.db_path, job_id)
        stored = stored_place(self.db_path, job_id)
        shown = shown_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Tilst",
            msg=(
                "ADR-0018 S4 Failure that matters: stored place is the typed place; "
                f"got {stored!r}"
            ),
        )
        self.assertEqual(
            shown,
            stored,
            msg="ADR-0018 S4 Failure that matters: shown place matches stored place",
        )
        self.assertEqual(
            after["company"],
            before["company"],
            msg="ADR-0018 S4 Failure that matters: companies are not part of this edit",
        )
        self.assertEqual(
            after["title"],
            before["title"],
            msg="ADR-0018 S4 Failure that matters: title is not part of this edit",
        )


class Adr0018S7AppliedManualDescriptionRetryTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)
        self.client = make_app_client(self._tmpdir.name, self.db_path)

    def tearDown(self):
        self._tmpdir.cleanup()

    def _applied_silent_job(self, suffix: str) -> int:
        link = f"https://careers.demant.com/job/aarhus/s7-{suffix}"
        ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
        job_id = job_id_for_link(self.db_path, link)
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        return job_id

    def _add_manual_description(self, job_id: int, text: str) -> None:
        resp = self.client.post(
            "/api/applied/raw-text",
            json={"job_id": job_id, "text": text},
        )
        self.assertEqual(
            resp.status_code,
            200,
            msg=f"ADR-0018 S7: operator adds a manual description; got {resp.status_code}",
        )

    def test_adr0018_s7_success_manual_description_stated_place_is_stored(self):
        """ADR-0018 S7 Success: Applied manual description states place as a place.

        Then: stored place is that stated place.
        """
        job_id = self._applied_silent_job("stated")
        self._add_manual_description(job_id, "Arbejdssted: Copenhagen")
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Copenhagen",
            msg=(
                "ADR-0018 S7 Success: stored place is that stated place; "
                f"got {stored!r}"
            ),
        )

    def test_adr0018_s7_success_alias_manual_description_stores_agreed_display(self):
        """ADR-0018 S7 Success (alias): stated path misses; whole catalog alias hits.

        Then: stored place is that alias's catalog agreed display name.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        job_id = self._applied_silent_job("alias")
        self._add_manual_description(
            job_id, "The team sits in Tilst. Full description follows."
        )
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Aarhus",
            msg=(
                "ADR-0018 S7 Success (alias): stored place is that alias's catalog "
                f"agreed display name; got {stored!r}"
            ),
        )

    def test_adr0018_s7_failure_retry_still_miss_stores_unknown(self):
        """ADR-0018 S7 Failure that matters: stated path and alias fallback still miss.

        Then: stored place is unknown.
        """
        job_id = self._applied_silent_job("miss")
        self._add_manual_description(
            job_id, "Great team, flexible hours, apply through the portal."
        )
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "unknown",
            msg=(
                "ADR-0018 S7 Failure that matters: stored place is unknown; "
                f"got {stored!r}"
            ),
        )

    def test_adr0018_s7_conflict_initial_parse_uses_full_available_stated_place(self):
        """ADR-0018 S7 Conflict: initial parse is not an Applied manual-description add.

        Then: stored place is that stated place from the full available data.
        """
        link = "https://careers.demant.com/job/aarhus/s7-conflict"
        with patch(
            "spejder.workflows.job_text_enrichment._get_position_page_context",
            return_value="Arbejdssted: Copenhagen",
        ), patch(
            "spejder.parsers.web_parser._get_position_page_context",
            return_value="Arbejdssted: Copenhagen",
        ):
            ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
        job_id = job_id_for_link(self.db_path, link)
        row = load_job_row(self.db_path, job_id)
        self.assertEqual(
            int(row.get("applied") or 0),
            0,
            msg="ADR-0018 S7 Conflict Given: position is not an Applied manual-description add",
        )
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Copenhagen",
            msg=(
                "ADR-0018 S7 Conflict: stored place is that stated place from the "
                f"full available data; got {stored!r}"
            ),
        )


if __name__ == "__main__":
    unittest.main()
