"""ADR-0015 use-case tests: Places tab (S1), place page (S5), Remote boundary (S6)."""

from __future__ import annotations

import os
import re
import tempfile
import unittest
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.server import create_app
from spejder.tests.adr0015_places_support import (
    insert_job,
    open_temp_db,
    place_names,
    place_rows,
    read_template,
    render_places_table_html,
)


class Adr0015S1PlacesTabFromOrganicPlacesTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s1_success_organic_place_appears_with_companies_columns(self):
        """ADR-0015 S1 Success: non-blank place becomes a Places catalog row.

        Then: that place appears as a catalog row with Companies-style columns
        (Promote, Avoid, Action, name, Added, stats, Aliases); blank-place
        positions do not create a row.
        """
        insert_job(
            self.db_path,
            "https://example.com/cph",
            place="Copenhagen",
            title="Role CPH",
        )
        insert_job(
            self.db_path,
            "https://example.com/blank",
            place="   ",
            title="Role Blank",
        )
        insert_job(
            self.db_path,
            "https://example.com/multi",
            place="Aarhus or Copenhagen",
            title="Role Multi",
        )

        names = place_names(self.db_path)
        self.assertIn("Copenhagen", names)
        self.assertIn("Aarhus or Copenhagen", names)
        self.assertNotIn("", names)
        self.assertFalse(any(not str(n).strip() for n in names))

        rows = place_rows(self.db_path)
        sample = next(r for r in rows if r["display_name"] == "Copenhagen")
        for key in (
            "promote",
            "avoid",
            "display_name",
            "created_at",
            "job_count",
            "alias_count",
        ):
            self.assertIn(key, sample, msg=f"ADR-0015 S1 Success: row needs {key}")

        table = render_places_table_html(rows)
        header = table[table.index("<thead>") : table.index("</thead>")]
        for label in (">Promote<", ">Avoid<", ">Action<", ">Added<", ">Aliases<"):
            self.assertIn(
                label,
                header,
                msg=f"ADR-0015 S1 Success: Places table needs column {label}",
            )
        self.assertTrue(
            ">Place<" in header or ">Name<" in header,
            msg="ADR-0015 S1 Success: Places table needs a place name column",
        )
        # Companies-style membership stats column is labeled Jobs (not only row job_count).
        self.assertIn(
            ">Jobs<",
            header,
            msg=(
                "ADR-0015 S1 Success: Places thead must include Companies-style "
                "stats column labeled Jobs"
            ),
        )
        self.assertLess(
            header.index(">Added<"),
            header.index(">Jobs<"),
            msg="ADR-0015 S1 Success: Jobs stats column follows Added (Companies order)",
        )
        self.assertLess(
            header.index(">Jobs<"),
            header.index(">Aliases<"),
            msg="ADR-0015 S1 Success: Jobs stats column precedes Aliases (Companies order)",
        )

        dashboard = read_template("dashboard.html")
        self.assertIn(
            "btn-places",
            dashboard,
            msg="ADR-0015 S1 Success: main dashboard must expose a Places tab",
        )
        self.assertIn(
            "panel-places",
            dashboard,
            msg="ADR-0015 S1 Success: main dashboard must expose a Places panel",
        )

    def test_adr0015_s1_failure_blank_places_invent_no_catalog_rows(self):
        """ADR-0015 S1 Failure that matters: blank place invents no catalog rows.

        Then: Places tab shows no catalog rows invented for blank place; Spejder
        does not invent placeholder place names.
        """
        insert_job(self.db_path, "https://example.com/b1", place="", title="A")
        insert_job(self.db_path, "https://example.com/b2", place="  ", title="B")

        rows = place_rows(self.db_path)
        self.assertEqual(
            rows,
            [],
            msg=(
                "ADR-0015 S1 Failure: blank place must not invent catalog rows; "
                f"got {[r.get('display_name') for r in rows]!r}"
            ),
        )


class Adr0015S5PlacePageTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)
        self.report_dir = os.path.join(self._tmpdir.name, "outbox")
        os.makedirs(self.report_dir, exist_ok=True)
        profile_path = os.path.join(self._tmpdir.name, "profile.json")
        runtime_profile = AppConfig()
        runtime_profile.save(profile_path)
        self.app = create_app(
            db_path=self.db_path,
            profile_path=profile_path,
            runtime_profile=runtime_profile,
            model_path="",
            report_dir=self.report_dir,
            get_title_translation_llm=lambda: None,
            persist_runtime_profile=lambda: None,
            reload_runtime_profile=lambda: None,
            queue_dashboard_rebuild=MagicMock(),
            cli_verbose=False,
        )
        self.client = TestClient(self.app)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s5_success_catalogued_place_page_lists_membership(self):
        """ADR-0015 S5 Success: catalogued place page lists positions and chrome.

        Then: page lists positions for that place (alias-resolved), shows a place
        heading and total, and offers rename/delete/back when catalogued;
        expandable aliases appear when extras exist beyond the display.
        """
        from spejder.tests.adr0015_places_support import (
            place_id,
            rename_place,
        )

        insert_job(
            self.db_path,
            "https://example.com/p1",
            place="Aarhus",
            title="Role 1",
        )
        insert_job(
            self.db_path,
            "https://example.com/p2",
            place="Aarhus",
            title="Role 2",
        )
        pid = place_id(self.db_path, "Aarhus")
        rename_place(self.db_path, pid, "Århus")

        resp = self.client.get("/place.html", params={"place": "Aarhus"})
        self.assertEqual(resp.status_code, 200)
        html = resp.text
        # Place heading (alias-resolved display), like Companies "<h1>… Positions</h1>".
        self.assertIn(
            "<h1>Århus Positions</h1>",
            html,
            msg="ADR-0015 S5 Success: place heading must use catalogued display name",
        )
        # Both membership titles must list (not either-or).
        self.assertIn(
            "Role 1",
            html,
            msg="ADR-0015 S5 Success: membership must list Role 1",
        )
        self.assertIn(
            "Role 2",
            html,
            msg="ADR-0015 S5 Success: membership must list Role 2",
        )
        # Real total chrome (Companies: class="company-total" + "Total in DB").
        self.assertIn(
            'class="place-total"',
            html,
            msg="ADR-0015 S5 Success: place page must show a real total (place-total)",
        )
        self.assertIn(
            "Total in DB:",
            html,
            msg="ADR-0015 S5 Success: place page total must state Total in DB",
        )
        self.assertIn(
            "/api/place/rename",
            html,
            msg="ADR-0015 S5 Success: catalogued page offers rename",
        )
        self.assertIn(
            "/api/place/delete",
            html,
            msg="ADR-0015 S5 Success: catalogued page offers delete",
        )
        # Back control like Companies (not a bare "back" substring).
        self.assertIn(
            'class="place-back-btn"',
            html,
            msg="ADR-0015 S5 Success: place page must offer place-back-btn",
        )
        self.assertIn(
            "backToFullReport()",
            html,
            msg="ADR-0015 S5 Success: Back must call backToFullReport()",
        )
        # Mirror Companies page: extras beyond display use expandable <details>.
        self.assertIn(
            '<details class="place-aliases">',
            html,
            msg=(
                "ADR-0015 S5 Success: expandable aliases must use "
                '<details class="place-aliases"> when extras exist beyond the display '
                "(Companies: company-aliases)"
            ),
        )
        self.assertIn(
            "</details>",
            html,
            msg="ADR-0015 S5 Success: place-aliases details element must close",
        )
        self.assertRegex(
            html,
            r'<details class="place-aliases">[\s\S]*?<summary\b',
            msg=(
                "ADR-0015 S5 Success: place-aliases details must include a summary "
                "(expandable control), like Companies"
            ),
        )

    def test_adr0015_s5_failure_uncatalogued_place_lists_without_catalog_chrome(self):
        """ADR-0015 S5 Failure that matters: uncatalogued place still lists.

        Then: positions still list; rename/delete catalog chrome is absent; Back
        remains; Spejder does not auto-create a catalog row solely from opening
        the page.
        """
        from spejder.tests.adr0015_places_support import resolve_place

        insert_job(
            self.db_path,
            "https://example.com/orphan2",
            place="Never Catalogued Place",
            title="Listed Role",
        )
        # Do not call ensure_places_from_jobs — place string stays uncatalogued.
        before = resolve_place(self.db_path, "Never Catalogued Place")
        self.assertFalse(
            before.catalogued,
            msg="ADR-0015 S5 Failure Given: place string must not be catalogued yet",
        )

        resp = self.client.get(
            "/place.html", params={"place": "Never Catalogued Place"}
        )
        self.assertEqual(resp.status_code, 200)
        html = resp.text
        self.assertIn("Listed Role", html)
        self.assertNotIn(
            "/api/place/rename",
            html,
            msg="ADR-0015 S5 Failure: uncatalogued page has no rename chrome",
        )
        self.assertNotIn(
            "/api/place/delete",
            html,
            msg="ADR-0015 S5 Failure: uncatalogued page has no delete chrome",
        )
        self.assertIn(
            'class="place-back-btn"',
            html,
            msg="ADR-0015 S5 Failure: Back remains (place-back-btn)",
        )
        self.assertIn(
            "backToFullReport()",
            html,
            msg="ADR-0015 S5 Failure: Back remains (backToFullReport)",
        )
        after = resolve_place(self.db_path, "Never Catalogued Place")
        self.assertFalse(
            after.catalogued,
            msg=(
                "ADR-0015 S5 Failure: opening the page must not auto-create a "
                "catalog row"
            ),
        )


class Adr0015S6RemoteNotForcedTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s6_success_work_type_remote_without_remote_place_row(self):
        """ADR-0015 S6 Success: work type covers remote; no invented Remote place.

        Then: Places has zero rows whose display is Remote; every remote/onsite
        distinction still comes only from work type; work type fields unchanged;
        no Places-only remote flag.
        """
        insert_job(
            self.db_path,
            "https://example.com/wt-remote",
            place="Copenhagen",
            work_type="remote",
            title="Remote via work type",
        )
        insert_job(
            self.db_path,
            "https://example.com/wt-onsite",
            place="Aarhus",
            work_type="onsite",
            title="Onsite via work type",
        )

        names = place_names(self.db_path)
        self.assertNotIn(
            "Remote",
            names,
            msg="ADR-0015 S6 Success: no Remote place row when no position place equals Remote",
        )
        self.assertTrue(
            any(r["display_name"] == "Copenhagen" for r in place_rows(self.db_path))
        )
        from spejder.db.connection import _connect

        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT work_type FROM jobs WHERE position_link=?",
                ("https://example.com/wt-remote",),
            )
            self.assertEqual(cur.fetchone()[0], "remote")
            cur.execute(
                "SELECT work_type FROM jobs WHERE position_link=?",
                ("https://example.com/wt-onsite",),
            )
            self.assertEqual(cur.fetchone()[0], "onsite")
        finally:
            conn.close()
        dashboard = read_template("dashboard.html")
        self.assertNotRegex(
            dashboard,
            r"(?i)places-only.?remote|remote.?place.?flag",
            msg="ADR-0015 S6 Success: no Places-only remote flag chrome",
        )

    def test_adr0015_s6_failure_literal_remote_place_is_organic_only(self):
        """ADR-0015 S6 Failure that matters: literal Remote place is organic only.

        Then: catalog contains exactly one row whose display matches that
        position's place string; Spejder has not added any second Remote (or
        synonym) row that no position carried; work-type values unchanged.
        """
        insert_job(
            self.db_path,
            "https://example.com/literal-remote",
            place="Remote",
            work_type="onsite",
            title="Literal Remote place",
        )
        rows = place_rows(self.db_path)
        remote_rows = [r for r in rows if r["display_name"] == "Remote"]
        self.assertEqual(
            len(remote_rows),
            1,
            msg=(
                "ADR-0015 S6 Failure: exactly one organic Remote place row; "
                f"got {[r['display_name'] for r in rows]!r}"
            ),
        )
        synonymish = [
            r
            for r in rows
            if r["display_name"].strip().lower() in {"remote", "fully remote", "wfh"}
            and r["display_name"] != "Remote"
        ]
        self.assertEqual(
            synonymish,
            [],
            msg="ADR-0015 S6 Failure: no invented Remote synonym rows",
        )
        from spejder.db.connection import _connect

        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT work_type FROM jobs WHERE position_link=?",
                ("https://example.com/literal-remote",),
            )
            self.assertEqual(cur.fetchone()[0], "onsite")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
