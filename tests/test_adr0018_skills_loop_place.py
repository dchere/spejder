"""ADR-0018 use-case tests: skills loop finds empty place (S8); unknown is not retried (S9)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.db import get_job_skills
from spejder.tests.adr0015_places_support import open_temp_db
from spejder.tests.adr0018_skills_loop_support import (
    SCOPE_STATES,
    job_was_rescored,
    leftover_blank_job,
    put_job_in_skills_scope,
    run_skills_loop,
    stamp_rescore_sentinel,
    unknown_place_job,
)
from spejder.tests.adr0018_stated_place_support import (
    seed_place_with_alias,
    stored_place,
)


class Adr0018S8SkillsLoopFindsEmptyPlaceTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def _scope_jobs(self, suffix: str) -> list[tuple[str, int]]:
        jobs: list[tuple[str, int]] = []
        for scope in SCOPE_STATES:
            job_id = leftover_blank_job(
                self.db_path,
                f"https://careers.demant.com/job/aarhus/s8-{suffix}-{scope.lower()}",
                title=f"S8 {suffix} {scope}",
                company=f"S8 {suffix} {scope} Co",
            )
            put_job_in_skills_scope(self.db_path, job_id, scope)
            stamp_rescore_sentinel(self.db_path, job_id)
            jobs.append((scope, job_id))
        return jobs

    def test_adr0018_s8_success_empty_place_page_stated_is_stored_and_rescored(self):
        """ADR-0018 S8 Success: empty place; page states place; skills already present.

        Then: after page fetch, stored place is that stated place from all
        available data; the job is rescored.
        """
        stated = "Tilst"
        jobs = self._scope_jobs("stated")
        run_skills_loop(self.db_path, page_text=f"Arbejdssted: {stated}")
        for scope, job_id in jobs:
            stored = stored_place(self.db_path, job_id)
            self.assertEqual(
                stored,
                stated,
                msg=(
                    "ADR-0018 S8 Success: after page fetch, stored place is that "
                    f"stated place from all available data ({scope}); got {stored!r}"
                ),
            )
            self.assertTrue(
                job_was_rescored(self.db_path, job_id),
                msg=f"ADR-0018 S8 Success: the job is rescored ({scope})",
            )

    def test_adr0018_s8_success_alias_empty_place_stores_agreed_display_and_rescored(
        self,
    ):
        """ADR-0018 S8 Success (alias): stated path misses; whole catalog alias hits.

        Then: stored place is that alias's catalog agreed display name; the job
        is rescored.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        jobs = self._scope_jobs("alias")
        run_skills_loop(
            self.db_path,
            page_text="Team based in Tilst. Apply via the portal.",
        )
        for scope, job_id in jobs:
            stored = stored_place(self.db_path, job_id)
            self.assertEqual(
                stored,
                "Aarhus",
                msg=(
                    "ADR-0018 S8 Success (alias): stored place is that alias's "
                    f"catalog agreed display name ({scope}); got {stored!r}"
                ),
            )
            self.assertTrue(
                job_was_rescored(self.db_path, job_id),
                msg=f"ADR-0018 S8 Success (alias): the job is rescored ({scope})",
            )

    def test_adr0018_s8_failure_empty_place_both_miss_stores_unknown_and_rescored(
        self,
    ):
        """ADR-0018 S8 Failure that matters: stated place and alias fallback both miss.

        Then: stored place is unknown; the job is rescored.
        """
        jobs = self._scope_jobs("miss")
        run_skills_loop(
            self.db_path,
            page_text="Join our growing product team. No office list is stated.",
        )
        for scope, job_id in jobs:
            stored = stored_place(self.db_path, job_id)
            self.assertEqual(
                stored,
                "unknown",
                msg=(
                    "ADR-0018 S8 Failure that matters: stored place is unknown "
                    f"({scope}); got {stored!r}"
                ),
            )
            self.assertTrue(
                job_was_rescored(self.db_path, job_id),
                msg=f"ADR-0018 S8 Failure that matters: the job is rescored ({scope})",
            )


class Adr0018S9UnknownIsNotRetryTriggerTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s9_success_unknown_place_is_not_retried(self):
        """ADR-0018 S9 Success: stored place already unknown; data now states place.

        Then: stored place stays unknown; place is not retried; unknown is not
        a retry trigger.
        """
        seed_place_with_alias(self.db_path, "Aarhus", "Tilst")
        job_id = unknown_place_job(
            self.db_path,
            "https://careers.demant.com/job/aarhus/s9-unknown",
            title="Already Unknown",
            skills=[],
        )
        self.assertEqual(
            stored_place(self.db_path, job_id),
            "unknown",
            msg="ADR-0018 S9 Success Given: stored place is already unknown",
        )
        self.assertEqual(
            get_job_skills(self.db_path, job_id),
            [],
            msg=(
                "ADR-0018 S9 Success Given: skills are missing so the skills "
                "loop processes this unknown-place job"
            ),
        )
        run_skills_loop(
            self.db_path,
            page_text="Arbejdssted: Tilst. The office is in Tilst.",
        )
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "unknown",
            msg=(
                "ADR-0018 S9 Success: stored place stays unknown; place is not "
                f"retried; unknown is not a retry trigger; got {stored!r}"
            ),
        )
        self.assertNotEqual(
            stored,
            "Tilst",
            msg=(
                "ADR-0018 S9 Success: place is not retried; stored place stays "
                "unknown even when available data now states Tilst"
            ),
        )
        self.assertNotEqual(
            stored,
            "Aarhus",
            msg=(
                "ADR-0018 S9 Success: place is not retried; stored place stays "
                "unknown even when a whole catalog alias now appears"
            ),
        )


if __name__ == "__main__":
    unittest.main()
