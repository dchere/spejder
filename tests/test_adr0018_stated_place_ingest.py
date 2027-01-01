"""ADR-0018 use-case tests: stated place at ingest (S1), silent email (S2), multi-office (S5)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.tests.adr0015_places_support import open_temp_db
from spejder.tests.adr0018_stated_place_support import (
    demant_doc,
    ingest_email,
    job_id_for_link,
    jobindex_title_only_doc,
    novo_stated_doc,
    run_later_place_resolution,
    stored_place,
)


class Adr0018S1EmailStatesPlaceTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s1_success_email_stated_place_is_stored(self):
        """ADR-0018 S1 Success: email states place as a place, including a dedicated field.

        Then: stored place is that stated place.
        """
        link = "https://careers.novonordisk.com/job/stated/s1-success"
        doc = novo_stated_doc(link, "Copenhagen")
        ingest_email(self.db_path, **doc)
        job_id = job_id_for_link(self.db_path, link)
        self.assertEqual(
            stored_place(self.db_path, job_id),
            "Copenhagen",
            msg="ADR-0018 S1 Success: stored place is that stated place",
        )

    def test_adr0018_s1_failure_after_dash_shop_hub_midt_leaves_place_empty(self):
        """ADR-0018 S1 Failure that matters: after-dash shop, hub, or Midt-split is not place.

        Then: stored place is empty, not that after-dash shop name, hub name, or Midt-split.
        """
        cases = (
            ("https://careers.demant.com/job/aarhus/shop-s1", "Store Assistant - Netto", "Netto"),
            ("https://careers.demant.com/job/aarhus/hub-s1", "Engineer - IT Hub", "IT Hub"),
            ("https://careers.demant.com/job/aarhus/midt-s1", "Engineer - Midt", "Midt"),
        )
        for link, anchor, crumb in cases:
            ingest_email(self.db_path, **demant_doc(link, anchor))
            job_id = job_id_for_link(self.db_path, link)
            stored = stored_place(self.db_path, job_id)
            self.assertEqual(
                stored,
                "",
                msg=(
                    "ADR-0018 S1 Failure that matters: stored place is empty, not "
                    f"that after-dash {crumb!r}; got {stored!r}"
                ),
            )
            self.assertNotEqual(stored, crumb)


class Adr0018S2EmailSilentPageMayStateTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s2_success_email_silent_leaves_place_empty(self):
        """ADR-0018 S2 Success: email does not state place.

        Then: place is left empty.
        """
        link = "https://careers.demant.com/job/aarhus/s2-empty"
        email = demant_doc(link, "Software Engineer")
        self.assertNotIn("·", email["html"])
        self.assertNotRegex(
            email["text"],
            r"(?i)(arbejdssted|kontorlokation|job location|location:)",
        )
        ingest_email(self.db_path, **email)
        job_id = job_id_for_link(self.db_path, link)
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "",
            msg=f"ADR-0018 S2 Success: place is left empty; got {stored!r}",
        )
        self.assertNotEqual(
            stored.lower(),
            "unknown",
            msg="ADR-0018 S2 Success: after ingest, stored place is empty and is not unknown",
        )

    def test_adr0018_s2_success_page_stated_place_is_taken_later(self):
        """ADR-0018 S2 Success (page): later page labels state place.

        Then: stored place is that stated place from the page.
        """
        labels = (
            (
                "https://careers.demant.com/job/aarhus/s2-arbejdssted",
                "Arbejdssted: Tilst",
                "Tilst",
            ),
            (
                "https://careers.demant.com/job/aarhus/s2-kontor",
                "Kontorlokation(er): Aarhus",
                "Aarhus",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-jobloc",
                "Job Location: Odense Employment Type: Full time",
                "Odense",
            ),
        )
        for link, page_text, expected in labels:
            if "danfoss" in link:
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

    def test_adr0018_s2_success_page_abbreviated_stated_place_is_stored_in_full(self):
        """ADR-0018 S2 Success (page): abbreviated stated place from the page.

        Then: stored place is that stated place from the page.
        """
        cases = (
            (
                "https://jobs.danfoss.com/job/controls/s2-st-louis",
                "Job Location: St. Louis Employment Type: Full Time",
                "St. Louis",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-washington-dc",
                "Job Location: Washington D.C. Employment Type: Full Time",
                "Washington D.C.",
            ),
        )
        for link, page_text, expected in cases:
            ingest_email(
                self.db_path,
                html=f'<a href="{link}">Controls Engineer</a>',
                text="Controls Engineer",
                link=link,
                title="Danfoss",
            )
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

    def test_adr0018_s2_failure_title_or_dash_does_not_guess_place(self):
        """ADR-0018 S2 Failure that matters: title or after-dash looks like a place.

        Then: place stays empty; place is not guessed from the title or from after-dash text.
        """
        title_link = "https://www.jobindex.dk/jobannonce/h1999181"
        ingest_email(
            self.db_path,
            **jobindex_title_only_doc(
                title_link, "Studentermedhjælper til IT i Aarhus"
            ),
        )
        title_id = job_id_for_link(self.db_path, title_link)
        title_stored = stored_place(self.db_path, title_id)
        self.assertEqual(
            title_stored,
            "",
            msg=(
                "ADR-0018 S2 Failure that matters: place stays empty; not guessed "
                f"from the title; got {title_stored!r}"
            ),
        )

        dash_link = "https://careers.demant.com/job/aarhus/s2-dash"
        ingest_email(
            self.db_path, **demant_doc(dash_link, "Software Engineer - Aarhus")
        )
        dash_id = job_id_for_link(self.db_path, dash_link)
        dash_stored = stored_place(self.db_path, dash_id)
        self.assertEqual(
            dash_stored,
            "",
            msg=(
                "ADR-0018 S2 Failure that matters: place stays empty; not guessed "
                f"from after-dash text; got {dash_stored!r}"
            ),
        )


class Adr0018S5MultiOfficeStatedStringTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s5_success_multi_office_stored_as_one_long_stated_string(self):
        """ADR-0018 S5 Success: source states several offices as one long string.

        Then: stored place is that long stated string.
        """
        link = "https://careers.novonordisk.com/job/multi/s5"
        ingest_email(
            self.db_path, **novo_stated_doc(link, "Copenhagen, Aarhus, Aalborg")
        )
        job_id = job_id_for_link(self.db_path, link)
        stored = stored_place(self.db_path, job_id)
        self.assertEqual(
            stored,
            "Copenhagen, Aarhus, Aalborg",
            msg=(
                "ADR-0018 S5 Success: stored place is that long stated string; "
                f"got {stored!r}"
            ),
        )
        self.assertNotEqual(
            stored,
            "Copenhagen",
            msg="ADR-0018 S5 Success: stored place is not a split city",
        )
        self.assertNotEqual(stored, "Aarhus")
        self.assertNotEqual(stored, "Aalborg")


if __name__ == "__main__":
    unittest.main()
