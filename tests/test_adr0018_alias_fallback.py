"""ADR-0018 use-case tests: whole-alias fallback when the stated path misses (S3)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.tests.adr0015_places_support import (
    insert_job,
    open_temp_db,
    place_id,
    set_avoid,
    set_promote,
)
from spejder.tests.adr0018_stated_place_support import (
    demant_doc,
    ingest_email,
    job_id_for_link,
    run_later_place_resolution,
    seed_place_with_alias,
    shown_place,
    stored_place,
)


class Adr0018S3AliasFallbackTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def _ingest_silent(self, suffix: str) -> int:
        link = f"https://careers.demant.com/job/aarhus/s3-{suffix}"
        ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
        job_id = job_id_for_link(self.db_path, link)
        self.assertEqual(
            stored_place(self.db_path, job_id),
            "",
            msg="ADR-0018 S3 Given: stated path missed; ingest left place empty",
        )
        return job_id

    def test_adr0018_s3_success_alias_tilst_stores_agreed_display_aarhus(self):
        """ADR-0018 S3 Success: whole alias Tilst hits; display name Aarhus is absent.

        Then: stored place is Aarhus; shown place is Aarhus.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        job_id = self._ingest_silent("success")
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="Team based in Tilst. Apply via the portal.",
        )
        self.assertEqual(
            stored,
            "Aarhus",
            msg=f"ADR-0018 S3 Success: stored place is Aarhus; got {stored!r}",
        )
        self.assertEqual(
            shown_place(self.db_path, job_id),
            "Aarhus",
            msg="ADR-0018 S3 Success: shown place is Aarhus",
        )

    def test_adr0018_s3_failure_short_alias_inside_longer_office_list_is_unknown(self):
        """ADR-0018 S3 Failure that matters: Copenhagen sits inside a longer office list.

        Then: stored place is unknown, not Copenhagen.
        """
        insert_job(
            self.db_path,
            "https://example.com/s3-cph",
            place="Copenhagen",
            title="Seed Copenhagen",
        )
        job_id = self._ingest_silent("failure")
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="Offices: Copenhagen, Aarhus, Aalborg. Apply here.",
        )
        self.assertEqual(
            stored,
            "unknown",
            msg=(
                "ADR-0018 S3 Failure that matters: stored place is unknown, not "
                f"Copenhagen; got {stored!r}"
            ),
        )
        self.assertNotEqual(stored, "Copenhagen")

    def test_adr0018_s3_conflict_promoted_alias_beats_neither_or_avoided(self):
        """ADR-0018 S3 Conflict: promoted alias and neither/avoided aliases both appear.

        Then: stored place is the promoted place's catalog agreed display name.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        seed_place_with_alias(self.db_path, "Odense", "Hjallese")
        set_promote(self.db_path, place_id(self.db_path, "Aarhus"), True, touch=True)
        job_id = self._ingest_silent("conflict-promoted")
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="You may work from Tilst or from Hjallese.",
        )
        self.assertEqual(
            stored,
            "Aarhus",
            msg=(
                "ADR-0018 S3 Conflict: stored place is the promoted place's "
                f"catalog agreed display name; got {stored!r}"
            ),
        )

    def test_adr0018_s3_conflict_neither_alias_beats_avoided_when_no_promoted(self):
        """ADR-0018 S3 Conflict: neither and avoided aliases appear; no promoted alias.

        Then: stored place is the neither place's catalog agreed display name.
        """
        seed_place_with_alias(self.db_path, "Odense", "Hjallese")
        seed_place_with_alias(self.db_path, "Esbjerg", "Jerne")
        set_avoid(self.db_path, place_id(self.db_path, "Esbjerg"), True, bulk=False)
        job_id = self._ingest_silent("conflict-neither")
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="You may work from Hjallese or from Jerne.",
        )
        self.assertEqual(
            stored,
            "Odense",
            msg=(
                "ADR-0018 S3 Conflict: stored place is the neither place's "
                f"catalog agreed display name; got {stored!r}"
            ),
        )

    def test_adr0018_s3_empty_only_avoided_alias_stores_that_avoided_display(self):
        """ADR-0018 S3 Empty: the only whole catalog alias is of an avoided place.

        Then: stored place is that avoided place's catalog agreed display name.
        """
        seed_place_with_alias(self.db_path, "Esbjerg", "Jerne")
        set_avoid(self.db_path, place_id(self.db_path, "Esbjerg"), True, bulk=False)
        job_id = self._ingest_silent("empty-avoided")
        stored = run_later_place_resolution(
            self.db_path,
            job_id,
            page_text="The office is in Jerne this season.",
        )
        self.assertEqual(
            stored,
            "Esbjerg",
            msg=(
                "ADR-0018 S3 Empty: stored place is that avoided place's catalog "
                f"agreed display name; got {stored!r}"
            ),
        )


if __name__ == "__main__":
    unittest.main()
