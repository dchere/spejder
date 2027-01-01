"""ADR-0018 remaining S2/S5 stated-place symptoms: translated Danish labels,
abbreviated `a.` cities, street-final `St.`, and slash-separated offices."""

from __future__ import annotations

import tempfile
import unittest
from unittest.mock import patch
from urllib.request import Request

from spejder.core import USER_PROFILE_PATH, load_runtime_profile, resolve_user_path
from spejder.tests.adr0015_places_support import open_temp_db
from spejder.tests.adr0018_stated_place_support import (
    demant_doc,
    ingest_email,
    job_id_for_link,
    load_job_row,
    run_later_place_resolution,
    stored_place,
)
from spejder.workflows.job_text_enrichment import _enrich_raw_text_with_position_page


class _HtmlResponse:
    def __init__(self, html: str):
        self._payload = html.encode("utf-8")
        self.headers = self

    def get(self, key, default=None):
        if str(key).lower() == "content-type":
            return "text/html; charset=utf-8"
        return default

    def get_content_charset(self):
        return "utf-8"

    def read(self):
        return self._payload

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def _workspace_runtime_profile():
    return load_runtime_profile(resolve_user_path(USER_PROFILE_PATH))


def run_profiled_later_place_resolution(
    db_path: str, job_id: int, *, page_text: str
) -> str:
    """Later resolution through production page fetch, including profile translation."""
    row = load_job_row(db_path, job_id)
    link = str(row.get("position_link") or "")
    html = f"<html><body>{page_text}</body></html>"

    def _fake_urlopen(req, timeout=8):
        del timeout
        url = req.full_url if isinstance(req, Request) else str(req)
        if url != link:
            raise AssertionError(f"ADR-0018 S2: unexpected page fetch {url!r}")
        return _HtmlResponse(html)

    profile = _workspace_runtime_profile()
    with patch("spejder.parsers.web_parser.urlopen", side_effect=_fake_urlopen):
        _enrich_raw_text_with_position_page(
            db_path, row, runtime_profile=profile
        )
    return stored_place(db_path, job_id)


def _ingest_silent_danfoss(db_path: str, link: str) -> int:
    ingest_email(
        db_path,
        html=f'<a href="{link}">Controls Engineer</a>',
        text="Controls Engineer",
        link=link,
        title="Danfoss",
    )
    return job_id_for_link(db_path, link)


class Adr0018S2RemainingPageStatedPlaceTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s2_success_page_danish_labels_after_profiled_translation_are_stored(
        self,
    ):
        """ADR-0018 S2 Success (page): Danish page labels after profiled later resolution.

        Then: stored place is that stated place from the page.
        """
        profile = _workspace_runtime_profile()
        self.assertTrue(
            str(profile.language_translation_model_1 or "").strip(),
            msg=(
                "ADR-0018 S2 Success (page): later resolution uses the workspace "
                "runtime profile translation path"
            ),
        )
        cases = (
            (
                "https://careers.demant.com/job/aarhus/s2-da-tilst-translated",
                "Arbejdssted: Tilst Vi søger en softwareudvikler.",
                "Tilst",
            ),
            (
                "https://careers.demant.com/job/aarhus/s2-da-sdr-omme-translated",
                (
                    "Arbejdssted: Sdr. Omme Ansættelsestype: Fuldtid "
                    "Vi søger en udvikler til teamet."
                ),
                "Sdr. Omme",
            ),
        )
        for link, page_text, expected in cases:
            ingest_email(self.db_path, **demant_doc(link, "Software Engineer"))
            job_id = job_id_for_link(self.db_path, link)
            self.assertEqual(
                stored_place(self.db_path, job_id),
                "",
                msg="ADR-0018 S2 Success (page) Given: ingest left place empty",
            )
            stored = run_profiled_later_place_resolution(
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

    def test_adr0018_s2_success_page_a_abbreviation_stated_place_is_stored_in_full(
        self,
    ):
        """ADR-0018 S2 Success (page): abbreviated `a.` stated place from the page.

        Then: stored place is that stated place from the page.
        """
        cases = (
            (
                "https://jobs.danfoss.com/job/controls/s2-frankfurt-a-main",
                "Job Location: Frankfurt a. Main Employment Type: Full Time",
                "Frankfurt a. Main",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-ludwigshafen-a-rhein",
                "Job Location: Ludwigshafen a. Rhein Employment Type: Full Time",
                "Ludwigshafen a. Rhein",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-halle-a-saale",
                "Job Location: Halle a. Saale Employment Type: Full Time",
                "Halle a. Saale",
            ),
        )
        for link, page_text, expected in cases:
            job_id = _ingest_silent_danfoss(self.db_path, link)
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

    def test_adr0018_s2_success_page_street_final_st_does_not_swallow_posting(self):
        """ADR-0018 S2 Success (page): street-final St. stated place from the page.

        Then: stored place is that stated place from the page.
        """
        cases = (
            (
                "https://jobs.danfoss.com/job/controls/s2-lake-st-careers",
                "Job Location: Lake St. Careers Page",
                "Lake St.",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s2-lake-st-engineer",
                "Job Location: Lake St. Software Engineer",
                "Lake St.",
            ),
        )
        for link, page_text, expected in cases:
            job_id = _ingest_silent_danfoss(self.db_path, link)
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


class Adr0018S5SlashSeparatedOfficesTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0018_s5_success_slash_separated_offices_stored_as_long_stated_string(
        self,
    ):
        """ADR-0018 S5 Success: source states several offices as one long string.

        Then: stored place is that long stated string.
        """
        cases = (
            (
                "https://jobs.danfoss.com/job/controls/s5-old-new-st",
                "Job Location: 100 Old St. / 12 New St. Employment Type: Full Time",
                "100 Old St. / 12 New St.",
            ),
            (
                "https://jobs.danfoss.com/job/controls/s5-lake-st-fort-st-john",
                "Job Location: Lake St. / Fort St. John Employment Type: Full Time",
                "Lake St. / Fort St. John",
            ),
        )
        for link, page_text, expected in cases:
            job_id = _ingest_silent_danfoss(self.db_path, link)
            self.assertEqual(
                stored_place(self.db_path, job_id),
                "",
                msg="ADR-0018 S5 Success Given: ingest left place empty",
            )
            stored = run_later_place_resolution(
                self.db_path, job_id, page_text=page_text
            )
            self.assertEqual(
                stored,
                expected,
                msg=(
                    "ADR-0018 S5 Success: stored place is that long stated string "
                    f"({page_text!r}); got {stored!r}"
                ),
            )


if __name__ == "__main__":
    unittest.main()
