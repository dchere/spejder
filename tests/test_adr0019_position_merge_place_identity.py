"""ADR-0019 use-case tests: position merge by title, company, and Places catalog identity."""

from __future__ import annotations

import tempfile
import unittest

from spejder.db.connection import _connect
from spejder.jobs.deduplication import merge_duplicate_positions
from spejder.tests.adr0015_places_support import (
    ensure_places,
    insert_job,
    open_temp_db,
    resolve_place,
)
from spejder.tests.adr0018_skills_loop_support import leftover_blank_job, run_skills_loop
from spejder.tests.adr0018_stated_place_support import (
    seed_place_with_alias,
    stored_place,
)


def _jobs_for_title_company(db_path: str, title: str, company: str) -> list[dict]:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT id, COALESCE(place, ''), COALESCE(position_link, '')
            FROM jobs
            WHERE title=? AND company=?
            ORDER BY id
            """,
            (title, company),
        )
        return [
            {
                "id": int(row[0]),
                "place": str(row[1] or ""),
                "position_link": str(row[2] or ""),
            }
            for row in cur.fetchall()
        ]
    finally:
        conn.close()


class Adr0019S1MatchingIdentityMergesTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0019_s1_success_same_title_company_catalog_place_merges(self):
        """ADR-0019 S1 Success: same title, company, and Places catalog identity.

        Then: one position remains for that title, company, and catalog place.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        title = "Platform Engineer"
        company = "Merge Catalog Co"
        insert_job(
            self.db_path,
            "https://example.com/s1-success-aarhus",
            place="Aarhus",
            title=title,
            company=company,
        )
        insert_job(
            self.db_path,
            "https://example.com/s1-success-tilst",
            place="Tilst",
            title=title,
            company=company,
        )
        ensure_places(self.db_path)
        aarhus = resolve_place(self.db_path, "Aarhus")
        tilst = resolve_place(self.db_path, "Tilst")
        self.assertTrue(
            aarhus.catalogued and tilst.catalogued,
            msg="ADR-0019 S1 Success Given: both stored places resolve in the Places catalog",
        )
        self.assertEqual(
            aarhus.id,
            tilst.id,
            msg="ADR-0019 S1 Success Given: stored places share Places catalog identity",
        )
        merge_duplicate_positions(self.db_path)
        remaining = _jobs_for_title_company(self.db_path, title, company)
        self.assertEqual(
            len(remaining),
            1,
            msg=(
                "ADR-0019 S1 Success: one position remains for that title, "
                f"company, and catalog place; got {remaining!r}"
            ),
        )

    def test_adr0019_s1_failure_different_catalog_places_do_not_merge(self):
        """ADR-0019 S1 Failure that matters: same title and company, different catalog places.

        Then: both positions remain; they are not merged.
        """
        title = "Platform Engineer"
        company = "Merge Distinct Co"
        insert_job(
            self.db_path,
            "https://example.com/s1-fail-cph",
            place="Copenhagen",
            title=title,
            company=company,
        )
        insert_job(
            self.db_path,
            "https://example.com/s1-fail-aarhus",
            place="Aarhus",
            title=title,
            company=company,
        )
        ensure_places(self.db_path)
        cph = resolve_place(self.db_path, "Copenhagen")
        aarhus = resolve_place(self.db_path, "Aarhus")
        self.assertNotEqual(
            cph.id,
            aarhus.id,
            msg="ADR-0019 S1 Failure Given: Places catalog identities differ",
        )
        merge_duplicate_positions(self.db_path)
        remaining = _jobs_for_title_company(self.db_path, title, company)
        self.assertEqual(
            len(remaining),
            2,
            msg=(
                "ADR-0019 S1 Failure that matters: both positions remain; they "
                f"are not merged; got {remaining!r}"
            ),
        )


class Adr0019S2EmptyOrUnknownSkippedTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0019_s2_failure_empty_or_unknown_place_is_not_merged(self):
        """ADR-0019 S2 Failure that matters: at least one stored place is empty or unknown.

        Then: those positions are not merged.
        """
        cases = (
            ("empty-empty", "", ""),
            ("unknown-unknown", "unknown", "unknown"),
            ("empty-real", "", "Copenhagen"),
            ("unknown-real", "unknown", "Aarhus"),
        )
        for suffix, place_a, place_b in cases:
            title = f"Skip Role {suffix}"
            company = f"Skip Co {suffix}"
            insert_job(
                self.db_path,
                f"https://example.com/s2-{suffix}-a",
                place=place_a,
                title=title,
                company=company,
            )
            insert_job(
                self.db_path,
                f"https://example.com/s2-{suffix}-b",
                place=place_b,
                title=title,
                company=company,
            )
        merge_duplicate_positions(self.db_path)
        for suffix, _place_a, _place_b in cases:
            title = f"Skip Role {suffix}"
            company = f"Skip Co {suffix}"
            remaining = _jobs_for_title_company(self.db_path, title, company)
            self.assertEqual(
                len(remaining),
                2,
                msg=(
                    "ADR-0019 S2 Failure that matters: those positions are not "
                    f"merged ({suffix}); got {remaining!r}"
                ),
            )


class Adr0019S3MergeAgainAfterSkillsPlacePassTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0019_s3_success_merge_again_after_skills_place_pass(self):
        """ADR-0019 S3 Success: empty place skipped first merge; pass fills same catalog place.

        Then: one position remains for that title, company, and catalog place.
        """
        title = "Platform Engineer"
        company = "Merge After Place Co"
        first_id = leftover_blank_job(
            self.db_path,
            "https://careers.demant.com/job/aarhus/s3-merge-a",
            title=title,
            company=company,
        )
        second_id = leftover_blank_job(
            self.db_path,
            "https://careers.demant.com/job/aarhus/s3-merge-b",
            title=title,
            company=company,
        )
        merge_duplicate_positions(self.db_path)
        after_first = _jobs_for_title_company(self.db_path, title, company)
        self.assertEqual(
            len(after_first),
            2,
            msg=(
                "ADR-0019 S3 Success Given: first merge skipped them while place "
                f"was empty; got {after_first!r}"
            ),
        )
        run_skills_loop(self.db_path, page_text="Arbejdssted: Copenhagen")
        self.assertEqual(
            stored_place(self.db_path, first_id),
            "Copenhagen",
            msg="ADR-0019 S3 Success Given: skills and place pass stored catalog place",
        )
        self.assertEqual(
            stored_place(self.db_path, second_id),
            "Copenhagen",
            msg="ADR-0019 S3 Success Given: skills and place pass stored catalog place",
        )
        ensure_places(self.db_path)
        first_ref = resolve_place(self.db_path, stored_place(self.db_path, first_id))
        second_ref = resolve_place(self.db_path, stored_place(self.db_path, second_id))
        self.assertEqual(
            first_ref.id,
            second_ref.id,
            msg=(
                "ADR-0019 S3 Success Given: both now share the same Places "
                "catalog identity"
            ),
        )
        merge_duplicate_positions(self.db_path)
        remaining = _jobs_for_title_company(self.db_path, title, company)
        self.assertEqual(
            len(remaining),
            1,
            msg=(
                "ADR-0019 S3 Success: one position remains for that title, "
                f"company, and catalog place; got {remaining!r}"
            ),
        )


if __name__ == "__main__":
    unittest.main()
