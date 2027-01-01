"""ADR-0018 S2 Success (page): remaining dotted-prefix and Saint-name stated places."""

from __future__ import annotations

import tempfile
import unittest

from spejder.tests.adr0015_places_support import open_temp_db
from spejder.tests.adr0018_stated_place_support import (
    demant_doc,
    ingest_email,
    job_id_for_link,
    run_later_place_resolution,
    stored_place,
)


class Adr0018S2PageDottedPrefixAndSaintNameTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s2_success_page_dotted_prefix_and_saint_name_stated_place_is_stored(
        self,
    ):
        """ADR-0018 S2 Success (page): dotted prefix or Saint name from the page.

        Then: stored place is that stated place from the page.
        """
        cases = (
            (
                "https://careers.demant.com/job/aarhus/s2-sdr-omme",
                "Arbejdssted: Sdr. Omme",
                "Sdr. Omme",
                "demant",
            ),
            (
                "https://careers.demant.com/job/aarhus/s2-skt-hans",
                "Arbejdssted: Skt. Hans",
                "Skt. Hans",
                "demant",
            ),
            (
                "https://careers.demant.com/job/aarhus/s2-kbh-k",
                "Arbejdssted: Kbh. K",
                "Kbh. K",
                "demant",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-sault-ste-marie",
                "Job Location: Sault Ste. Marie Employment Type: Full Time",
                "Sault Ste. Marie",
                "danfoss",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-ste-anne",
                "Job Location: Ste. Anne",
                "Ste. Anne",
                "danfoss",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-lake-st-louis",
                "Job Location: Lake St. Louis Employment Type: Full Time",
                "Lake St. Louis",
                "danfoss",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-fort-st-john",
                "Job Location: Fort St. John",
                "Fort St. John",
                "danfoss",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-mount-st-helens",
                "Job Location: Mount St. Helens",
                "Mount St. Helens",
                "danfoss",
            ),
        )
        for link, page_text, expected, source in cases:
            if source == "danfoss":
                ingest_email(
                    self.db_path,
                    html=f'<a href="{link}">Controls Engineer</a>',
                    text="Controls Engineer",
                    link=link,
                    title="Danfoss",
                )
            else:
                ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
            job_id = job_id_for_link(self.db_path, link)
            self.assertEqual(
                stored_place(self.db_path, job_id),
                "",
                msg="ADR-0018 S2 Success (page) Given: ingest left place empty",
            )
            stored = run_later_place_resolution(
                self.db_path, job_id, page_text=page_text
            )
            self.assertEqual(
                stored,
                expected,
                msg=(
                    "ADR-0018 S2 Success (page): stored place is that stated place "
                    f"from the page ({page_text!r}); got {stored!r}"
                ),
            )


if __name__ == "__main__":
    unittest.main()
