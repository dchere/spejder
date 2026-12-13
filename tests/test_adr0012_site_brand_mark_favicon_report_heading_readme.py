"""ADR-0012 use-case tests: shared favicon, report heading mark, README illustration.

Integration / scenario tests only. Production seams via GUI-served report and
company dashboard HTML (`_render_html_dashboard`, `/company.html`) and the
user-facing package README. Missing seams fail as AssertionError.
"""

from __future__ import annotations

import os
import re
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.db import ensure_db, upsert_job
from spejder.managers.dashboard_manager import _render_html_dashboard
from spejder.server import create_app

REPORT_TITLE = "Positions Report"
PACKAGE_README = Path(__file__).resolve().parents[1] / "README.md"

_ICON_LINK_RE = re.compile(
    r"""<link\b[^>]*\brel\s*=\s*["'](?:shortcut\s+)?icon["'][^>]*>""",
    re.I,
)
_HREF_RE = re.compile(r"""\bhref\s*=\s*["']([^"']+)["']""", re.I)
_PAGE_HEADER_RE = re.compile(
    r"""<div\b[^>]*\bclass=["'][^"']*\bpage-header\b[^"']*["'][^>]*>(.*?)</div>""",
    re.I | re.DOTALL,
)
_H1_RE = re.compile(r"<h1\b[^>]*>(.*?)</h1>", re.I | re.DOTALL)
_BRAND_MARK_RE = re.compile(
    r"""<(?:img|svg)\b[^>]*(?:"""
    r"""\bclass=["'][^"']*\b(?:brand-mark|site-brand|brand)\b[^"']*["']"""
    r"""|"""
    r"""\b(?:data-brand-mark|data-site-brand)\b"""
    r"""|"""
    r"""\balt=["'][^"']*\b(?:brand|spejder|logo)\b[^"']*["']"""
    r"""|"""
    r"""\bsrc=["'][^"']*(?:brand|favicon|logo|spejder)[^"']*["']"""
    r""")[^>]*/?>"""
    r"""|"""
    r"""<(?:img|svg)\b[^>]*\bclass=["'][^"']*\b(?:brand-mark|site-brand)\b[^"']*["'][^>]*>.*?</(?:img|svg)>""",
    re.I | re.DOTALL,
)
_README_IMAGE_RE = re.compile(
    r"""!\[[^\]]*\]\(([^)\s]+)(?:\s+"[^"]*")?\)"""
    r"""|"""
    r"""<img\b[^>]*\bsrc=["']([^"']+)["'][^>]*>""",
    re.I,
)


def _create_gui_app(db_path: str, report_dir: str) -> TestClient:
    profile_path = os.path.join(os.path.dirname(db_path), "profile.json")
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


def _write_report_html(report_dir: str, title: str = REPORT_TITLE) -> str:
    report_path = os.path.join(report_dir, "report.html")
    _render_html_dashboard(
        [],
        [],
        [],
        report_path,
        title,
        runtime_profile=AppConfig(),
        db_path=os.path.join(report_dir, "jobs.db"),
    )
    return report_path


def _favicon_targets(html: str) -> list[str]:
    targets: list[str] = []
    for link in _ICON_LINK_RE.findall(html):
        href = _HREF_RE.search(link)
        if href:
            targets.append(href.group(1).strip())
    return targets


def _normalize_favicon_target(href: str) -> str:
    value = href.strip()
    if value.startswith("./"):
        value = value[2:]
    if "?" in value:
        value = value.split("?", 1)[0]
    return value.lstrip("/")


def _page_h1_text(html: str) -> str:
    match = _H1_RE.search(html)
    if not match:
        raise AssertionError("ADR-0012: missing main <h1>")
    text = re.sub(r"<[^>]+>", "", match.group(1))
    return re.sub(r"\s+", " ", text).strip()


def _page_header_html(html: str) -> str:
    match = _PAGE_HEADER_RE.search(html)
    if not match:
        raise AssertionError("ADR-0012: missing report heading row (.page-header)")
    return match.group(0)


def _brand_mark_before_title(header_html: str) -> re.Match[str] | None:
    h1 = _H1_RE.search(header_html)
    if not h1:
        return None
    before_title = header_html[: h1.start()]
    matches = list(_BRAND_MARK_RE.finditer(before_title))
    if not matches:
        return None
    return matches[-1]


def _readme_text() -> str:
    if not PACKAGE_README.is_file():
        raise AssertionError(f"ADR-0012: missing user-facing package README at {PACKAGE_README}")
    return PACKAGE_README.read_text(encoding="utf-8")


def _readme_image_targets(text: str) -> list[str]:
    targets: list[str] = []
    for match in _README_IMAGE_RE.finditer(text):
        target = (match.group(1) or match.group(2) or "").strip()
        if target:
            targets.append(target)
    return targets


def _resolve_readme_asset(target: str) -> Path:
    raw = target.split("?", 1)[0].strip()
    path = Path(raw)
    if path.is_absolute():
        return path
    return (PACKAGE_README.parent / path).resolve()


class _Adr0012Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.report_dir = os.path.join(self.tmpdir, "outbox")
        os.makedirs(self.report_dir, exist_ok=True)
        ensure_db(self.db_path)
        upsert_job(
            self.db_path,
            {
                "source": "Test",
                "company": "Acme",
                "title": "Engineer",
                "position_link": "https://example.com/acme-engineer",
                "raw_text": "raw",
            },
        )
        _write_report_html(self.report_dir, REPORT_TITLE)
        self.client = _create_gui_app(self.db_path, self.report_dir)

    def tearDown(self):
        self._tmpdir.cleanup()

    def _get_report_html(self) -> str:
        response = self.client.get("/report.html")
        self.assertEqual(response.status_code, 200, msg="ADR-0012: report page must be served")
        return response.text

    def _get_company_dashboard_html(self) -> str:
        response = self.client.get("/company.html", params={"company": "Acme"})
        self.assertEqual(
            response.status_code,
            200,
            msg="ADR-0012: company dashboard page must be served",
        )
        return response.text


# ---------------------------------------------------------------------------
# S1 — Shared favicon on served dashboard and report
# ---------------------------------------------------------------------------


class Adr0012S1SharedFaviconTest(_Adr0012Case):
    def test_adr0012_s1_success_dashboard_and_report_share_one_favicon_target(self):
        """ADR-0012 S1 Success: dashboard and report HTML declare the same site-favicon resource.

        Then: Both pages' HTML declare the same site-favicon resource (one shared
        product brand favicon target, not two different favicon targets).
        """
        report_html = self._get_report_html()
        dashboard_html = self._get_company_dashboard_html()

        report_targets = [_normalize_favicon_target(t) for t in _favicon_targets(report_html)]
        dashboard_targets = [
            _normalize_favicon_target(t) for t in _favicon_targets(dashboard_html)
        ]

        self.assertTrue(
            report_targets,
            msg=(
                "ADR-0012 S1 Success: report HTML must declare a site-favicon "
                "(link rel=icon) resource"
            ),
        )
        self.assertTrue(
            dashboard_targets,
            msg=(
                "ADR-0012 S1 Success: dashboard HTML must declare a site-favicon "
                "(link rel=icon) resource"
            ),
        )
        self.assertEqual(
            set(report_targets),
            set(dashboard_targets),
            msg=(
                "ADR-0012 S1 Success: dashboard and report must share one favicon "
                f"target; report={report_targets!r} dashboard={dashboard_targets!r}"
            ),
        )
        self.assertEqual(
            len(set(report_targets)),
            1,
            msg=(
                "ADR-0012 S1 Success: one shared product brand favicon target, "
                f"not multiple; got {report_targets!r}"
            ),
        )

    def test_adr0012_s1_failure_page_usable_when_favicon_missing(self):
        """ADR-0012 S1 Failure that matters: page body usable when favicon missing/fails.

        Then: The page body remains fully usable (navigation and content still work);
        absence of a tab icon does not blank the page or replace the main heading.
        """
        # Given: favicon bytes absent from the served tree (no brand icon files).
        for name in os.listdir(self.report_dir):
            if "favicon" in name.lower() or "brand" in name.lower():
                os.remove(os.path.join(self.report_dir, name))

        report_html = self._get_report_html()
        targets = _favicon_targets(report_html)
        for href in targets:
            path = href if href.startswith("/") else f"/{href}"
            icon_response = self.client.get(path)
            self.assertIn(
                icon_response.status_code,
                (200, 404),
                msg="ADR-0012 S1 Failure: favicon request must not take down the server",
            )

        heading = _page_h1_text(report_html)
        self.assertEqual(
            heading,
            REPORT_TITLE,
            msg=(
                "ADR-0012 S1 Failure: absence of a tab icon must not blank or "
                "replace the main heading"
            ),
        )
        self.assertIn(
            'id="btn-relevant"',
            report_html,
            msg="ADR-0012 S1 Failure: navigation controls must remain usable",
        )
        self.assertIn(
            'id="panel-relevant"',
            report_html,
            msg="ADR-0012 S1 Failure: page content panels must remain present",
        )
        self.assertNotRegex(
            report_html,
            r"<body[^>]*>\s*</body>",
            msg="ADR-0012 S1 Failure: page body must not be blanked",
        )


# ---------------------------------------------------------------------------
# S2 — Small brand mark before the report title
# ---------------------------------------------------------------------------


class Adr0012S2ReportHeadingMarkTest(_Adr0012Case):
    def test_adr0012_s2_success_brand_mark_immediately_before_positions_report_title(self):
        """ADR-0012 S2 Success: brand-mark element immediately before report title text.

        Then: The heading row contains a brand-mark image (or equivalent mark element)
        immediately before the visible report title text; that title text is present
        and equals the usual report heading (including "Positions Report"); the mark
        does not replace the title text.
        """
        report_html = self._get_report_html()
        header = _page_header_html(report_html)
        heading = _page_h1_text(report_html)

        self.assertEqual(
            heading,
            REPORT_TITLE,
            msg=(
                "ADR-0012 S2 Success: title text must equal the usual report heading "
                f"({REPORT_TITLE!r}); mark must not replace it"
            ),
        )
        self.assertIn(
            REPORT_TITLE,
            header,
            msg="ADR-0012 S2 Success: Positions Report title must remain in the heading row",
        )

        mark = _brand_mark_before_title(header)
        self.assertIsNotNone(
            mark,
            msg=(
                "ADR-0012 S2 Success: heading row must contain a brand-mark image "
                "(or equivalent mark element) immediately before the title text"
            ),
        )
        h1 = _H1_RE.search(header)
        assert h1 is not None and mark is not None
        between = header[mark.end() : h1.start()]
        # Immediately before: no intervening element nodes (whitespace text only).
        self.assertFalse(
            re.search(r"<[^>]+>", between),
            msg=(
                "ADR-0012 S2 Success: brand mark must be immediately before the "
                "visible report title text (no intervening element nodes; "
                f"found {between!r})"
            ),
        )
        self.assertEqual(
            between.strip(),
            "",
            msg=(
                "ADR-0012 S2 Success: only insignificant whitespace may sit between "
                "the brand mark and the title text"
            ),
        )
        # Mark does not replace title: h1 still carries the title string.
        self.assertIn(REPORT_TITLE, h1.group(1))

    def test_adr0012_s2_failure_title_remains_when_heading_brand_image_missing(self):
        """ADR-0012 S2 Failure that matters: title remains when heading brand image fails.

        Then: The report title text remains present in the heading row and equals the
        usual report heading; the heading row is not left with only a failed or
        missing image and no title text.
        """
        # Given: heading brand image file absent from the served tree.
        for root, _dirs, files in os.walk(self.report_dir):
            for name in files:
                lower = name.lower()
                if any(token in lower for token in ("brand", "logo", "mark", "favicon")):
                    os.remove(os.path.join(root, name))

        report_html = self._get_report_html()
        header = _page_header_html(report_html)
        heading = _page_h1_text(report_html)

        self.assertEqual(
            heading,
            REPORT_TITLE,
            msg=(
                "ADR-0012 S2 Failure: report title text must remain and equal the "
                f"usual heading ({REPORT_TITLE!r}) when the brand image is missing"
            ),
        )
        self.assertIn(
            REPORT_TITLE,
            header,
            msg=(
                "ADR-0012 S2 Failure: heading row must not be left with only a "
                "failed/missing image and no title text"
            ),
        )
        # Title text is real content, not only an image alt / empty heading.
        self.assertTrue(
            re.search(rf"<h1\b[^>]*>\s*{re.escape(REPORT_TITLE)}\s*</h1>", header, re.I)
            or REPORT_TITLE in re.sub(r"<[^>]+>", "", header),
            msg="ADR-0012 S2 Failure: title text must be present as readable heading text",
        )


# ---------------------------------------------------------------------------
# S3 — Quiet brand illustration on the package README
# ---------------------------------------------------------------------------


class Adr0012S3ReadmeIllustrationTest(unittest.TestCase):
    def test_adr0012_s3_success_readme_includes_brand_illustration_with_prose(self):
        """ADR-0012 S3 Success: README includes brand illustration; prose remains.

        Then: The README includes a brand-illustration image from that asset; the
        product name and opening README prose/headings remain present; the
        illustration does not replace the product name or that opening text.
        """
        text = _readme_text()
        images = _readme_image_targets(text)
        # Brand illustration must be the shipped in-repo brand asset — path/name
        # tied to brand mark / brand illustration (not any arbitrary README image).
        brand_illustration = [
            target
            for target in images
            if re.search(
                r"(?:^|/)(?:brand(?:[-_/].*)?(?:mark|illustration|logo)?"
                r"|spejder[-_]?(?:brand|mark|logo|illustration)"
                r"|brand[-_]?mark"
                r"|brand[-_]?illustration)(?:\.[a-z0-9]+)?$",
                target,
                re.I,
            )
            or re.search(
                r"brand[-_]?mark|brand[-_]?illustration|spejder[-_]?brand",
                target,
                re.I,
            )
        ]
        self.assertTrue(
            brand_illustration,
            msg=(
                "ADR-0012 S3 Success: README must include a brand-illustration image "
                "from the product brand asset (path/name tied to brand mark / "
                f"brand illustration); got image targets {images!r}"
            ),
        )
        chosen = brand_illustration[0]
        self.assertLessEqual(
            text.find(chosen),
            1200,
            msg="ADR-0012 S3 Success: brand illustration should appear near README top matter",
        )

        self.assertRegex(
            text,
            r"(?im)^#\s*spejder\b",
            msg="ADR-0012 S3 Success: product name heading must remain present",
        )
        self.assertIn(
            "Local CLI",
            text,
            msg="ADR-0012 S3 Success: opening README prose must remain present",
        )
        # Illustration does not replace product name / opening text: both coexist.
        self.assertNotEqual(
            re.sub(r"\s+", " ", text).strip(),
            f"![brand]({chosen})",
            msg="ADR-0012 S3 Success: illustration must not replace product name or opening text",
        )
        self.assertIn("## Features", text)

    def test_adr0012_s3_failure_readme_prose_readable_when_illustration_absent(self):
        """ADR-0012 S3 Failure that matters: README prose readable if illustration absent.

        Then: All README prose and headings remain readable; missing illustration does
        not remove or blank the product name or feature text.
        """
        text_before = _readme_text()
        images = _readme_image_targets(text_before)
        renamed: list[tuple[Path, Path]] = []
        try:
            # Given: illustration file(s) referenced by README are absent on disk.
            for target in images:
                asset = _resolve_readme_asset(target)
                if asset.is_file():
                    absent = asset.with_name(asset.name + ".adr0012-missing")
                    asset.rename(absent)
                    renamed.append((asset, absent))
                    self.assertFalse(asset.is_file())

            text = _readme_text()
            self.assertRegex(
                text,
                r"(?im)^#\s*spejder\b",
                msg=(
                    "ADR-0012 S3 Failure: missing illustration must not remove or blank "
                    "the product name"
                ),
            )
            self.assertIn(
                "## Features",
                text,
                msg="ADR-0012 S3 Failure: feature headings must remain readable",
            )
            self.assertIn(
                "Interactive dashboard",
                text,
                msg="ADR-0012 S3 Failure: feature text must remain readable",
            )
            without_images = _README_IMAGE_RE.sub("", text).strip()
            self.assertGreater(
                len(without_images),
                200,
                msg=(
                    "ADR-0012 S3 Failure: README must remain prose-readable "
                    "without illustration"
                ),
            )
        finally:
            for original, absent in renamed:
                if absent.is_file() and not original.is_file():
                    absent.rename(original)


if __name__ == "__main__":
    unittest.main()
