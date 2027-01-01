"""ADR-0018 use-case tests: leftover stored places (S6)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.tests.adr0015_places_support import (
    ensure_places,
    insert_job,
    open_temp_db,
    place_rows,
)
from spejder.tests.adr0018_skills_loop_support import leftover_blank_job, run_skills_loop
from spejder.tests.adr0018_stated_place_support import (
    run_later_place_resolution,
    stored_place,
)


class Adr0018S6AlreadyStoredRowsStayTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s6_success_already_stored_wrong_guessed_place_stays(self):
        """ADR-0018 S6 Success: already stored wrong guessed place stays as it was.

        Then: that already stored wrong guessed place stays as it was.
        """
        wrong_id = insert_job(
            self.db_path,
            "https://example.com/s6-wrong",
            place="Netto",
            title="Already Wrong",
        )
        run_later_place_resolution(self.db_path, wrong_id, page_text="")
        ensure_places(self.db_path)
        place_rows(self.db_path)
        wrong_stored = stored_place(self.db_path, wrong_id)
        self.assertEqual(
            wrong_stored,
            "Netto",
            msg=(
                "ADR-0018 S6 Success: that already stored wrong guessed place "
                f"stays as it was; got {wrong_stored!r}"
            ),
        )

    def test_adr0018_s6_failure_leftover_blank_skills_loop_stores_found_place(self):
        """ADR-0018 S6 Failure that matters: leftover blank in skills-loop scope.

        Then: after page fetch, stored place is that found place; stored place
        is not blank.
        """
        found_place = "Tilst"
        blank_id = leftover_blank_job(
            self.db_path,
            "https://careers.demant.com/job/aarhus/s6-leftover-blank",
            title="Leftover Blank",
        )
        self.assertEqual(
            stored_place(self.db_path, blank_id),
            "",
            msg="ADR-0018 S6 Failure that matters Given: leftover stored place is blank",
        )
        run_skills_loop(
            self.db_path,
            page_text=f"Arbejdssted: {found_place}",
        )
        stored = stored_place(self.db_path, blank_id)
        self.assertEqual(
            stored,
            found_place,
            msg=(
                "ADR-0018 S6 Failure that matters: after page fetch, stored place "
                f"is that found place; got {stored!r}"
            ),
        )
        self.assertNotEqual(
            stored.strip(),
            "",
            msg="ADR-0018 S6 Failure that matters: stored place is not blank",
        )


if __name__ == "__main__":
    unittest.main()
