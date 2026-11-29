"""ADR-0004 use-case tests: Portrait panel report heading and hidden-until-mode.

Integration / scenario tests only. Extends chrome for the same Portrait panel
as ADR-0003 (same-page card stack). Does not replace ADR-0003 S1 card-stack Then.
"""

from __future__ import annotations

import os
import re
import tempfile
import unittest

from spejder.config import AppConfig
from spejder.managers.dashboard_manager import _render_html_dashboard


def _profile_with_langs(*langs: str, portrait_path: str = "") -> AppConfig:
    kwargs: dict = {
        "user_skills": ["python"],
        "missing_skills_suggestions": ["docker"],
        "default_cv_path": "",
        "default_portrait_path": portrait_path or "./portrait.txt",
        "language_checker_engine": "fasttext",
        "language_checker_model_path": "/fake/lid.176.ftz",
        "language_checker_threshold": 0.8,
        "language_checker_min_letters": 4,
    }
    padded = list(langs) + ["", "", ""]
    for i in range(1, 4):
        lang = (padded[i - 1] or "").strip()
        kwargs[f"language_translation_source_{i}"] = lang
        kwargs[f"language_translation_model_{i}"] = f"/fake/opus-{lang}" if lang else ""
    return AppConfig(**kwargs)


def _render_portrait_page(tmpdir: str, profile: AppConfig, title: str = "Test dashboard") -> str:
    out_html = os.path.join(tmpdir, "dashboard.html")
    _render_html_dashboard(
        [],
        [],
        [],
        out_html,
        title,
        runtime_profile=profile,
        db_path=os.path.join(tmpdir, "jobs.db"),
    )
    with open(out_html, encoding="utf-8") as handle:
        return handle.read()


def _extract_js_function_body(text: str, name: str) -> str:
    pattern = re.compile(
        rf"(?:async\s+)?function\s+{re.escape(name)}\s*\([^)]*\)\s*\{{",
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        raise AssertionError(f"ADR-0004: function {name!r} not found in dashboard HTML")
    start = match.end() - 1
    depth = 0
    for i, ch in enumerate(text[start:], start=start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
    raise AssertionError(f"ADR-0004: unbalanced braces for {name!r}")


def _page_h1(html: str) -> str:
    match = re.search(r"<h1>(.*?)</h1>", html, flags=re.DOTALL)
    if not match:
        raise AssertionError("ADR-0004: missing main dashboard <h1>")
    return re.sub(r"\s+", " ", match.group(1)).strip()


class _Adr0004Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str) -> AppConfig:
        return _profile_with_langs(*langs, portrait_path=self.portrait_path)


# ---------------------------------------------------------------------------
# S1 — Page title stays the report title
# ---------------------------------------------------------------------------


class Adr0004S1PageTitleTest(_Adr0004Case):
    def test_adr0004_s1_success_and_failure_heading_is_report_title_not_block_label(self):
        """ADR-0004 S1 Success + Failure: main <h1> is report title, not a card block label.

        Success Then: visible main heading equals that report's usual heading and is
        not a Portrait / Reflection / Voice block label.
        Failure Then: with a voice (or other) block label on a card, the main heading
        is not equal to that card's block label.
        """
        report_title = "Test dashboard"
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile, title=report_title)

        # Failure Given: a voice (or other block) label is present on a card.
        panel = html[html.index('id="panel-portrait"') :]
        self.assertRegex(
            panel,
            r"(?i)Voice\s*\(\s*English\s*\)|data-block=[\"']voice:en[\"']",
            msg="ADR-0004 S1 Failure Given: voice block label must be on a card",
        )
        voice_card_label = "Voice (English)"
        self.assertIn(voice_card_label, panel)

        heading = _page_h1(html)
        # Success: equals the usual report heading.
        self.assertEqual(heading, report_title)
        self.assertIn(f"<h1>{report_title}</h1>", html)
        # Success + Failure: not a Portrait / Reflection / Voice block label.
        self.assertNotEqual(heading, voice_card_label)
        self.assertNotRegex(html, r"<h1>\s*Voice\s*\(")
        self.assertNotRegex(html, r"(?i)<h1>\s*Reflection\s*</h1>")
        self.assertNotRegex(html, r"(?i)<h1>\s*(Who I am \(Portrait\)|Portrait)\s*</h1>")
        # Document <title> stays the report title too (page title chrome).
        self.assertIn(f"<title>{report_title}</title>", html)


# ---------------------------------------------------------------------------
# S2 — Portrait panel hidden until Portrait mode
# ---------------------------------------------------------------------------


class Adr0004S2HiddenUntilPortraitModeTest(_Adr0004Case):
    def test_adr0004_s2_success_panel_hidden_on_non_portrait_tab(self):
        """ADR-0004 S2 Success: Portrait panel not visible off Portrait; cards stay on page."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)

        # Bootstrap cards stay on the same page (inside panel-portrait).
        panel_start = html.index('id="panel-portrait"')
        panel = html[panel_start:]
        self.assertIn('data-block="portrait"', panel)
        self.assertIn('data-block="reflection"', panel)
        self.assertRegex(panel, r'data-block=["\']voice:en["\']')

        # Starts not visible: hidden class + CSS gated so .hidden wins over display:flex.
        self.assertIn('id="panel-portrait" class="portrait-wrap hidden"', html)
        self.assertIn(".portrait-wrap:not(.hidden)", html)

        # Default / non-Portrait tab content is what is shown (Relevant starts visible).
        self.assertIn('id="panel-relevant" class="grid"', html)
        self.assertNotIn('id="panel-relevant" class="grid hidden"', html)
        self.assertIn("currentMode = 'relevant'", html)

    def test_adr0004_s2_failure_leave_portrait_keeps_panel_hidden_shows_tab(self):
        """ADR-0004 S2 Failure: leave Portrait → panel hidden; that tab's content remains shown."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        set_mode = _extract_js_function_body(html, "setMode")

        # Leaving portrait (mode !== 'portrait') keeps the portrait panel hidden.
        self.assertIn("panelPortrait.classList.toggle('hidden', !isPortrait)", set_mode)
        # That tab's own content remains what is shown (not the portrait stack).
        self.assertIn("panelRelevant.classList.toggle('hidden', !isRelevant)", set_mode)
        self.assertIn("panelSkills.classList.toggle('hidden', !isSkills)", set_mode)
        self.assertIn("panelCompanies) panelCompanies.classList.toggle('hidden', !isCompanies)", set_mode)
        # Portrait is only shown when mode is portrait — not left visible after leave.
        self.assertIn("const isPortrait = mode === 'portrait'", set_mode)
        # Cards remain on the same page (DOM still under panel-portrait).
        self.assertIn('id="panel-portrait"', html)
        self.assertIn('data-block="portrait"', html)


if __name__ == "__main__":
    unittest.main()
