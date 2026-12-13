"""ADR-0012 use-case tests: shared favicon, report heading mark, README illustration.

Integration / scenario tests only. Production seams via GUI-served report and
company dashboard HTML (`_render_html_dashboard`, `/company.html`) and the
user-facing package README. Missing seams fail as AssertionError.
"""

from __future__ import annotations

import os
import re
import struct
import tempfile
import unittest
import zlib
from pathlib import Path
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.db import ensure_db, upsert_job
from spejder.managers.dashboard_manager import _render_html_dashboard
from spejder.server import create_app

REPORT_TITLE = "Positions Report"
PACKAGE_README = Path(__file__).resolve().parents[1] / "README.md"
FAVICON_PNG = PACKAGE_README.parent / "static" / "favicon.png"
# GitHub-visible band: large enough to read, not a 100% first-viewport hero.
README_ILLUSTRATION_MAX_DISPLAY_PX = 400
README_ILLUSTRATION_MIN_DISPLAY_PX = 320
# Source pixels so a 320–400 display is not an upsample of a 64/256 dump.
README_ILLUSTRATION_MIN_SOURCE_PX = 512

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


_H1_SPEJDER_RE = re.compile(r"(?im)^#\s*spejder\b[^\n]*")
_FIRST_H2_RE = re.compile(r"(?m)^##\s")
_HTML_WIDTH_PX_RE = re.compile(r"""\bwidth\s*=\s*["'](\d+)["']""", re.I)
_HTML_WIDTH_PCT_RE = re.compile(
    r"""\bwidth\s*=\s*["']100%["']|\bwidth\s*:\s*100%|\b100vw\b""",
    re.I,
)
_CENTER_ATTR_RE = re.compile(
    r"""align\s*=\s*["']center["']|text-align\s*:\s*center|<center\b""",
    re.I,
)
_PNG_SIGNATURE = b"\x89PNG\r\n\x1a\n"


def _readme_prefix_before_h2(text: str) -> str:
    match = _FIRST_H2_RE.search(text)
    return text[: match.start()] if match else text


def _strip_readme_images(text: str) -> str:
    return _README_IMAGE_RE.sub("", text)


def opening_pitch(text: str) -> str:
    """First prose paragraph after the product-name heading, ignoring images."""
    prefix = _readme_prefix_before_h2(text)
    after_h1 = _H1_SPEJDER_RE.sub("", prefix, count=1)
    prose = _strip_readme_images(after_h1)
    for para in re.split(r"\n\s*\n", prose):
        line = re.sub(r"\s+", " ", para).strip(" \t-")
        if line:
            return line
    return ""


def _brand_illustration_targets(text: str) -> list[str]:
    images = _readme_image_targets(text)
    branded = []
    for target in images:
        if re.search(
            r"brand[-_]?mark|brand[-_]?illustration|spejder[-_]?brand",
            target,
            re.I,
        ) or re.search(
            r"(?:^|/)(?:brand(?:[-_/].*)?(?:mark|illustration|logo)?"
            r"|spejder[-_]?(?:brand|mark|logo|illustration)"
            r"|brand[-_]?mark"
            r"|brand[-_]?illustration)(?:\.[a-z0-9]+)?$",
            target,
            re.I,
        ):
            branded.append(target)
    return branded or images


def png_has_used_alpha(path: Path) -> bool:
    """True when the PNG has an alpha channel that is actually punched (not fully opaque)."""
    data = path.read_bytes()
    if not data.startswith(_PNG_SIGNATURE):
        return False
    pos = 8
    ihdr = None
    idats: list[bytes] = []
    while pos + 8 <= len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        ctype = data[pos + 4 : pos + 8]
        chunk = data[pos + 8 : pos + 8 + length]
        pos += 12 + length
        if ctype == b"IHDR":
            ihdr = struct.unpack(">IIBBBBB", chunk)
        elif ctype == b"IDAT":
            idats.append(chunk)
        elif ctype == b"IEND":
            break
    if ihdr is None or not idats:
        return False
    width, height, _bit, color_type, _comp, _filt, _inter = ihdr
    # 4 = greyscale+alpha, 6 = RGBA. RGB (2) with no tRNS is an opaque fill.
    if color_type not in (4, 6):
        return False
    channels = 2 if color_type == 4 else 4
    raw = zlib.decompress(b"".join(idats))
    bpp = channels

    def paeth(a: int, b: int, c: int) -> int:
        p = a + b - c
        pa, pb, pc = abs(p - a), abs(p - b), abs(p - c)
        if pa <= pb and pa <= pc:
            return a
        if pb <= pc:
            return b
        return c

    prev = bytearray(width * bpp)
    index = 0
    for _y in range(height):
        filter_type = raw[index]
        index += 1
        row = bytearray(raw[index : index + width * bpp])
        index += width * bpp
        for x, value in enumerate(row):
            left = row[x - bpp] if x >= bpp else 0
            up = prev[x]
            up_left = prev[x - bpp] if x >= bpp else 0
            if filter_type == 1:
                row[x] = (value + left) & 255
            elif filter_type == 2:
                row[x] = (value + up) & 255
            elif filter_type == 3:
                row[x] = (value + ((left + up) // 2)) & 255
            elif filter_type == 4:
                row[x] = (value + paeth(left, up, up_left)) & 255
        prev = row
        alpha_index = channels - 1
        for pixel in range(width):
            if row[pixel * bpp + alpha_index] < 255:
                return True
    return False


def png_ihdr_size(path: Path) -> tuple[int, int] | None:
    data = path.read_bytes()
    if not data.startswith(_PNG_SIGNATURE):
        return None
    pos = 8
    while pos + 8 <= len(data):
        length = struct.unpack(">I", data[pos : pos + 4])[0]
        ctype = data[pos + 4 : pos + 8]
        chunk = data[pos + 8 : pos + 8 + length]
        pos += 12 + length
        if ctype == b"IHDR":
            width, height = struct.unpack(">II", chunk[:8])
            return width, height
        if ctype == b"IEND":
            break
    return None


def illustration_display_width_px(img_markup: str) -> int | None:
    if _HTML_WIDTH_PCT_RE.search(img_markup):
        return 10_000
    match = _HTML_WIDTH_PX_RE.search(img_markup)
    if match:
        return int(match.group(1))
    return None


def composed_readme_header_issues(text: str) -> list[str]:
    """Gaps vs first-row centered illustration, then title, then pitch."""
    issues: list[str] = []
    h1 = _H1_SPEJDER_RE.search(text)
    if h1 is None:
        issues.append("product name heading missing")
    pitch = opening_pitch(text)
    if not pitch:
        issues.append("opening pitch missing")
    prefix = _readme_prefix_before_h2(text)
    stripped = prefix.lstrip()
    first_line = stripped.splitlines()[0] if stripped else ""
    if first_line.lstrip().startswith("#"):
        issues.append(
            "first row must be a centered illustration, not the product-name heading line"
        )
    if h1 is not None:
        h1_line = text[h1.start() :].splitlines()[0]
        if _README_IMAGE_RE.search(h1_line):
            issues.append(
                "illustration must not sit on the same line as the product-name title"
            )
    img = _README_IMAGE_RE.search(prefix)
    if img is None:
        issues.append(
            "centered first-row illustration missing (must appear before the first ## section)"
        )
        return issues
    wrap = prefix[max(0, img.start() - 240) : img.end() + 80]
    if not _CENTER_ATTR_RE.search(wrap):
        issues.append("illustration is not centered (align=center or equivalent)")
    after_img = prefix[img.end() :]
    if h1 is not None and not _H1_SPEJDER_RE.search(after_img):
        issues.append(
            "product name as the title must follow as readable prose below the illustration row"
        )
    if pitch and h1 is not None:
        h1_after_img = _H1_SPEJDER_RE.search(after_img)
        if h1_after_img is not None:
            between_img_and_title = after_img[: h1_after_img.start()]
            if re.search(r"[A-Za-z]{8,}", _strip_readme_images(between_img_and_title)):
                issues.append("opening pitch must follow below the title, not before it")
    img_markup = img.group(0)
    if _HTML_WIDTH_PCT_RE.search(img_markup):
        issues.append("illustration is a full-bleed / first-viewport dominant hero")
    width = illustration_display_width_px(img_markup)
    if width is not None:
        if width > README_ILLUSTRATION_MAX_DISPLAY_PX:
            issues.append("illustration is a first-viewport dominant hero")
        if width < README_ILLUSTRATION_MIN_DISPLAY_PX:
            issues.append(
                "illustration display width is too small for a high-resolution first row "
                f"(need {README_ILLUSTRATION_MIN_DISPLAY_PX}–"
                f"{README_ILLUSTRATION_MAX_DISPLAY_PX}px, not a downsample)"
            )
    targets = _brand_illustration_targets(prefix) or _readme_image_targets(prefix)
    asset = _resolve_readme_asset(targets[0])
    if not asset.is_file():
        issues.append(f"illustration file missing: {asset}")
    else:
        if not png_has_used_alpha(asset):
            issues.append(
                "illustration PNG is not true transparent (opaque fill / unused alpha; "
                "must match punched-alpha tab icon, not a filled dump)"
            )
        size = png_ihdr_size(asset)
        if size is None or min(size) < README_ILLUSTRATION_MIN_SOURCE_PX:
            issues.append(
                "illustration source is a pixelated downsample "
                f"(need width and height >= {README_ILLUSTRATION_MIN_SOURCE_PX}px; "
                f"got {size!r})"
            )
    if FAVICON_PNG.is_file() and not png_has_used_alpha(FAVICON_PNG):
        issues.append("browser tab icon is not punched-alpha")
    return issues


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
    def test_adr0012_s3_success_quiet_composed_header_transparent_illustration(self):
        """ADR-0012 S3 Success: first-row centered high-resolution illustration.

        Then: The README’s first row is a centered high-resolution true-transparent
        brand illustration (same punched-through family as the browser tab icon,
        not an opaque filled dump, not a pixelated downsample); the product name
        as the title and the one-line opening pitch follow as readable prose below
        that row, not on the same line as the illustration; the illustration does
        not replace the name or the opening pitch; the illustration is not a
        first-viewport dominant hero.
        """
        text = _readme_text()
        self.assertRegex(
            text,
            r"(?im)^#\s*spejder\b",
            msg="ADR-0012 S3 Success: product name as the title must remain present",
        )
        pitch = opening_pitch(text)
        self.assertTrue(
            pitch,
            msg="ADR-0012 S3 Success: one-line opening pitch must remain present",
        )
        images = _readme_image_targets(text)
        brand_illustration = _brand_illustration_targets(text)
        self.assertTrue(
            brand_illustration,
            msg=(
                "ADR-0012 S3 Success: README must reference a brand illustration; "
                f"got image targets {images!r}"
            ),
        )
        chosen = brand_illustration[0]
        asset = _resolve_readme_asset(chosen)
        self.assertTrue(
            asset.is_file(),
            msg=f"ADR-0012 S3 Success: illustration file must exist in the repo ({asset})",
        )
        header_issues = composed_readme_header_issues(text)
        self.assertEqual(
            header_issues,
            [],
            msg=(
                "ADR-0012 S3 Success: first row must be a centered high-resolution "
                "true-transparent illustration, then title, then pitch "
                f"(not same-line as the heading, not a hero); issues={header_issues!r}"
            ),
        )
        self.assertTrue(
            png_has_used_alpha(asset),
            msg=(
                "ADR-0012 S3 Success: illustration must be true transparent "
                "(alpha used / punched-through), the same kind of mark as favicon.png, "
                "not an opaque filled dump"
            ),
        )
        size = png_ihdr_size(asset)
        self.assertIsNotNone(size, msg="ADR-0012 S3 Success: illustration must be a PNG")
        assert size is not None
        self.assertGreaterEqual(
            min(size),
            README_ILLUSTRATION_MIN_SOURCE_PX,
            msg=(
                "ADR-0012 S3 Success: illustration source must be high-resolution "
                f"(>={README_ILLUSTRATION_MIN_SOURCE_PX}px), not a pixelated downsample "
                f"(got {size!r})"
            ),
        )
        if FAVICON_PNG.is_file():
            self.assertTrue(
                png_has_used_alpha(FAVICON_PNG),
                msg="ADR-0012 S3 Success: browser tab icon must be punched-alpha",
            )
        prefix = _readme_prefix_before_h2(text)
        first_line = prefix.lstrip().splitlines()[0] if prefix.strip() else ""
        self.assertFalse(
            first_line.lstrip().startswith("#"),
            msg=(
                "ADR-0012 S3 Success: first markdown/HTML content must be a centered "
                "img, not the product name heading"
            ),
        )
        h1 = _H1_SPEJDER_RE.search(text)
        self.assertIsNotNone(h1)
        assert h1 is not None
        h1_line = text[h1.start() :].splitlines()[0]
        self.assertIsNone(
            _README_IMAGE_RE.search(h1_line),
            msg=(
                "ADR-0012 S3 Success: illustration must not sit on the same line "
                "as the product-name title"
            ),
        )
        img = _README_IMAGE_RE.search(prefix)
        self.assertIsNotNone(img)
        assert img is not None
        self.assertLess(
            img.start(),
            h1.start(),
            msg="ADR-0012 S3 Success: name heading and pitch must exist after the image",
        )
        wrap = prefix[max(0, img.start() - 240) : img.end() + 80]
        self.assertRegex(
            wrap,
            _CENTER_ATTR_RE,
            msg="ADR-0012 S3 Success: first-row illustration must be centered (align=center)",
        )
        width = illustration_display_width_px(img.group(0))
        self.assertIsNotNone(
            width,
            msg="ADR-0012 S3 Success: illustration must declare a pixel display width",
        )
        assert width is not None
        self.assertGreaterEqual(
            width,
            README_ILLUSTRATION_MIN_DISPLAY_PX,
            msg=(
                "ADR-0012 S3 Success: display width must be large enough "
                f"({README_ILLUSTRATION_MIN_DISPLAY_PX}–"
                f"{README_ILLUSTRATION_MAX_DISPLAY_PX}px)"
            ),
        )
        self.assertLessEqual(
            width,
            README_ILLUSTRATION_MAX_DISPLAY_PX,
            msg="ADR-0012 S3 Success: illustration must not be a first-viewport dominant hero",
        )
        self.assertNotEqual(
            re.sub(r"\s+", " ", text).strip(),
            f"![brand]({chosen})",
            msg="ADR-0012 S3 Success: illustration must not replace product name or opening pitch",
        )
        self.assertIn(pitch[:20], text)

    def test_adr0012_s3_failure_readme_prose_readable_when_illustration_absent(self):
        """ADR-0012 S3 Failure that matters: README prose readable if illustration absent.

        Then: All README prose remains readable; the product name as the title and
        the opening pitch remain present and are not blanked; missing illustration
        does not replace or remove that name or opening.
        """
        text_before = _readme_text()
        pitch_before = opening_pitch(text_before)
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
            pitch = opening_pitch(text)
            self.assertTrue(
                pitch,
                msg=(
                    "ADR-0012 S3 Failure: opening pitch must remain present and not blanked"
                ),
            )
            self.assertEqual(
                pitch,
                pitch_before,
                msg="ADR-0012 S3 Failure: missing illustration must not replace the opening pitch",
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
