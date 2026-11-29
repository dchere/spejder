"""ADR-0003 use-case tests: Portrait, Reflection, and per-language voice bootstrap.

Integration / scenario tests only. Production code is expected to satisfy
`spejder.workflows.bootstrap_blocks` and the Portrait-page card stack in the
dashboard. Missing production seams fail as AssertionError (not collection errors).
"""

from __future__ import annotations

import importlib
import os
import re
import tempfile
import threading
import unittest
from datetime import date, datetime, timezone
from unittest.mock import MagicMock, patch

from spejder.config import AppConfig
from spejder.db import (
    ensure_db,
    set_job_applied,
    set_job_company_feedback,
    set_job_interview_stopped,
    upsert_job,
)
from spejder.db.connection import _connect
from spejder.managers.dashboard_manager import _render_html_dashboard

SORRY = "Sorry — there isn’t enough data right now to say something specific."
UPDATE_HINT = "Generate once first."


def _bootstrap():
    """Load the ADR-0003 bootstrap workflow seam (AssertionError if missing)."""
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0003: missing spejder.workflows.bootstrap_blocks "
            "(Portrait / Reflection / voice Update·Generate·Save·Copy)"
        ) from exc


def _require(bp, name: str):
    obj = getattr(bp, name, None)
    if obj is None:
        raise AssertionError(f"ADR-0003: bootstrap_blocks.{name} is required")
    return obj


def _profile_with_langs(*langs: str, portrait_path: str = "", reflection_dir: str = "") -> AppConfig:
    """English always + optional non-English slots from langs (empty string = empty slot)."""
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


def _insert_applied(db_path: str, link: str, company: str = "Acme") -> int:
    upsert_job(
        db_path,
        {
            "source": "Test",
            "company": company,
            "title": "Engineer",
            "position_link": link,
            "raw_text": "Python role",
            "description": "English job description about APIs",
        },
    )
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT id FROM jobs WHERE position_link=?", (link,))
        job_id = int(cur.fetchone()[0])
    finally:
        conn.close()
    set_job_applied(db_path, job_id, True)
    return job_id


def _set_job_updated_at(db_path: str, job_id: int, when: datetime) -> None:
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET updated_at=? WHERE id=?",
            (when.astimezone(timezone.utc).isoformat(), int(job_id)),
        )
        conn.commit()
    finally:
        conn.close()


def _force_cover_letter(db_path: str, job_id: int, text: str, when: datetime | None = None) -> None:
    """Fixture helper: write cover letter + optional updated_at (bypasses write-once gate)."""
    stamp = (when or datetime.now(timezone.utc)).astimezone(timezone.utc).isoformat()
    conn = _connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute(
            "UPDATE jobs SET cover_letter=?, cover_letter_requested=1, updated_at=? WHERE id=?",
            (text, stamp, int(job_id)),
        )
        conn.commit()
    finally:
        conn.close()


def _write(path: str, text: str) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


def _render_portrait_page(tmpdir: str, profile: AppConfig) -> str:
    out_html = os.path.join(tmpdir, "dashboard.html")
    _render_html_dashboard(
        [],
        [],
        [],
        out_html,
        "Test dashboard",
        runtime_profile=profile,
        db_path=os.path.join(tmpdir, "jobs.db"),
    )
    with open(out_html, encoding="utf-8") as handle:
        return handle.read()


def _mock_llm(return_text: str = "Draft line"):
    llm = MagicMock()
    llm.generate.return_value = return_text
    return llm


def _patch_confident_detector(lang: str = "da", confidence: float = 0.95):
    """Stub FastText so letter mining sees a confident in-set language (fake lid path)."""
    detector = MagicMock()
    detector.predict.return_value = ([f"__label__{lang}"], [confidence])
    return patch(
        "spejder.managers.language_manager.detection._get_language_checker_detector",
        return_value=detector,
    )


class _Adr0003Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.report_dir = os.path.join(self.tmpdir, "outbox")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        os.makedirs(self.report_dir, exist_ok=True)
        ensure_db(self.db_path)
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        _write(self.cv_path, "Senior Python engineer with API experience.")

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str) -> AppConfig:
        profile = _profile_with_langs(*langs, portrait_path=self.portrait_path)
        profile.default_cv_path = self.cv_path
        return profile

    def _prompt(self, llm: MagicMock) -> str:
        self.assertTrue(llm.generate.called, "ADR-0003: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))


# ---------------------------------------------------------------------------
# S1 — Flat card stack, labels, independent chrome
# ---------------------------------------------------------------------------


class Adr0003S1CardStackTest(_Adr0003Case):
    def test_adr0003_s1_success_flat_card_stack_chrome(self):
        """ADR-0003 S1 Success: Portrait, Reflection, EN+L voice; each card Update/Generate/Save/Copy."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        # Page title must stay the dashboard title (block loop must not shadow it).
        self.assertIn("<h1>Test dashboard</h1>", html)
        self.assertNotRegex(html, r"<h1>\s*Voice\s*\(")
        # display:flex only when panel is shown — otherwise Portrait leaks onto every tab.
        self.assertIn(".portrait-wrap:not(.hidden)", html)
        self.assertIn('id="panel-portrait" class="portrait-wrap hidden"', html)
        panel = html[html.index('id="panel-portrait"') :]
        # Who-I-am + Reflection (not voice-language labels)
        self.assertRegex(panel, r"(?i)who[- ]?i[- ]?am|portrait")
        self.assertRegex(panel, r"(?i)>?\s*Reflection\s*<")
        self.assertNotRegex(
            panel,
            r'(?i)data-block=["\']voice:(?:portrait|reflection)["\']',
        )
        # Voice cards identify languages
        self.assertRegex(panel, r'(?i)data-block=["\']voice:en["\']|Voice\s*\(?\s*English|voice[^<]*English')
        self.assertRegex(panel, r'(?i)data-block=["\']voice:da["\']|Voice\s*\(?\s*da|Danish|voice[^<]*\bda\b')
        for label in ("Update", "Generate", "Save", "Copy"):
            # Each of the four cards exposes the chrome label
            self.assertGreaterEqual(
                len(re.findall(rf">\s*{label}\s*<", panel)),
                4,
                msg=f"ADR-0003 S1: expected {label} on each of 4 cards",
            )
        self.assertNotIn("Regenerate portrait", panel)

    def test_adr0003_s1_empty_no_empty_slot_skeleton(self):
        """ADR-0003 S1 Empty: three slots, two non-empty → EN + those two only."""
        profile = self._profile("da", "uk", "")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = html[html.index('id="panel-portrait"') :]
        voice_blocks = re.findall(r'data-block=["\']voice:([^"\']+)["\']', panel, flags=re.I)
        self.assertEqual(
            sorted(voice_blocks),
            ["da", "en", "uk"],
            msg="ADR-0003 S1 Empty: voice cards must be EN + two non-empty optionals only",
        )
        self.assertEqual(len(voice_blocks), 3)
        self.assertNotIn("voice:fr", panel.lower())

    def test_adr0003_s1_conflict_three_optionals_no_hard_cap(self):
        """ADR-0003 S1 Conflict: three non-empty optionals → EN + all three (no 2-cap)."""
        profile = self._profile("da", "uk", "fr")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = html[html.index('id="panel-portrait"') :]
        voice_blocks = re.findall(r'data-block=["\']voice:([^"\']+)["\']', panel, flags=re.I)
        self.assertEqual(
            sorted(voice_blocks),
            ["da", "en", "fr", "uk"],
            msg="ADR-0003 S1 Conflict: no artificial hard cap of two optionals",
        )

    def test_adr0003_s1_conflict_dirty_save_and_copy_textarea(self):
        """ADR-0003 S1 Conflict: clean Portrait Save disabled; dirty voice L Save enabled; Copy=textarea."""
        profile = self._profile("da")
        _write(self.portrait_path, "Committed portrait text")
        bp = _bootstrap()
        save = _require(bp, "save_block_text")
        chrome_state = _require(bp, "chrome_state")
        save("voice:da", profile, "Committed Danish voice")
        portrait_chrome = chrome_state(
            "portrait",
            profile,
            textarea="Committed portrait text",
        )
        voice_chrome = chrome_state(
            "voice:da",
            profile,
            textarea="Edited Danish voice draft",
        )
        self.assertFalse(portrait_chrome["save_enabled"])
        self.assertTrue(voice_chrome["save_enabled"])
        self.assertEqual(portrait_chrome["copy_text"], "Committed portrait text")
        self.assertEqual(voice_chrome["copy_text"], "Edited Danish voice draft")

    def test_adr0003_s1_failure_empty_portrait_save_disabled(self):
        """ADR-0003 S1 Failure that matters: empty Portrait textarea → Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome_state = _require(bp, "chrome_state")
        chrome = chrome_state("portrait", profile, textarea="")
        self.assertFalse(chrome["save_enabled"])


# ---------------------------------------------------------------------------
# S2 — Voice Update vs Generate
# ---------------------------------------------------------------------------


class Adr0003S2VoiceUpdateGenerateTest(_Adr0003Case):
    def test_adr0003_s2_success_voice_update_day_window_preserve_diff_accept_copy(self):
        """ADR-0003 S2 Success: Voice Update since-day + preserve; diff; accept bumps date; Copy; Portrait intact."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 1, 10)
        _write(self.portrait_path, "Portrait committed")
        bp.save_block_text("voice:da", profile, "Prior Danish voice")
        bp.set_last_generated_day("voice:da", profile, d)

        before = _insert_applied(self.db_path, "https://example.com/before")
        after = _insert_applied(self.db_path, "https://example.com/after", company="Beta")
        _force_cover_letter(
            self.db_path,
            before,
            "Gammel dansk ansøgning BEFORE_MARKER",
            datetime(2026, 1, 5, 12, 0, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            "Ny dansk ansøgning AFTER_MARKER",
            datetime(2026, 1, 12, 12, 0, tzinfo=timezone.utc),
        )

        llm = _mock_llm("Accepted Danish voice")
        with _patch_confident_detector("da"):
            result = bp.prepare_update("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior Danish voice", prompt)
        self.assertIn("AFTER_MARKER", prompt)
        self.assertNotIn("BEFORE_MARKER", prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")
        self.assertIn("diff-line", result["diff_html"])

        bp.accept_block("voice:da", profile, "Accepted Danish voice")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Accepted Danish voice")
        self.assertGreater(bp.last_generated_day("voice:da", profile), d)
        chrome = bp.chrome_state(
            "voice:da",
            profile,
            textarea="Accepted Danish voice",
        )
        self.assertEqual(chrome["copy_text"], "Accepted Danish voice")
        self.assertEqual(_bootstrap().load_block_text("portrait", profile), "Portrait committed")

    def test_adr0003_s2_conflict_voice_generate_full_corpus_no_preserve(self):
        """ADR-0003 S2 Conflict: Voice Generate full corpus; no preserve-prior; diff; accept sets date."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 1, 10)
        bp.save_block_text("voice:da", profile, "Prior Danish voice")
        bp.set_last_generated_day("voice:da", profile, d)
        before = _insert_applied(self.db_path, "https://example.com/g-before")
        after = _insert_applied(self.db_path, "https://example.com/g-after", company="Beta")
        _force_cover_letter(
            self.db_path,
            before,
            "Gammel BEFORE_GEN",
            datetime(2026, 1, 5, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            "Ny AFTER_GEN",
            datetime(2026, 1, 12, tzinfo=timezone.utc),
        )
        llm = _mock_llm("Fresh Danish voice")
        with _patch_confident_detector("da"):
            result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("BEFORE_GEN", prompt)
        self.assertIn("AFTER_GEN", prompt)
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("voice:da", profile, "Fresh Danish voice")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Fresh Danish voice")
        self.assertGreater(
            bp.last_generated_day("voice:da", profile),
            d,
            msg="ADR-0003 S2 Conflict: accept must set/update last-generated date (not leave old D)",
        )

    def test_adr0003_s2_failure_decline_leaves_committed_and_date(self):
        """ADR-0003 S2 Failure that matters: decline without accept leaves voice file + date; Portrait unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 1, 10)
        _write(self.portrait_path, "Portrait committed")
        bp.save_block_text("voice:da", profile, "Custom voice")
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/decline")
        _force_cover_letter(self.db_path, job, "Dansk brev")
        llm = _mock_llm("Would-be draft")
        bp.prepare_update("voice:da", self.db_path, profile, llm)
        # decline: no accept_block / no save of draft
        self.assertEqual(bp.load_block_text("voice:da", profile), "Custom voice")
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        self.assertEqual(bp.load_block_text("portrait", profile), "Portrait committed")

    def test_adr0003_s2_empty_update_disabled_until_first_generate_accept(self):
        """ADR-0003 S2 Empty: no last-generated → Update disabled + hint; Generate available."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = bp.chrome_state("voice:da", profile, textarea="")
        self.assertFalse(chrome["update_enabled"])
        self.assertEqual(chrome["update_hint"], UPDATE_HINT)
        self.assertTrue(chrome["generate_enabled"])


# ---------------------------------------------------------------------------
# S3 — Portrait Update vs Generate
# ---------------------------------------------------------------------------


class Adr0003S3PortraitUpdateGenerateTest(_Adr0003Case):
    def test_adr0003_s3_success_portrait_update_corpus_preserve_diff_accept(self):
        """ADR-0003 S3 Success: Portrait Update CV+Have+Want+day feedback; preserve; bump date; voice intact."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 2, 1)
        _write(self.portrait_path, "Prior portrait")
        bp.set_last_generated_day("portrait", profile, d)
        bp.save_block_text("voice:da", profile, "Voice stays")
        old_fb = _insert_applied(self.db_path, "https://example.com/fb-old")
        new_fb = _insert_applied(self.db_path, "https://example.com/fb-new", company="Beta")
        set_job_interview_stopped(self.db_path, old_fb, True)
        set_job_interview_stopped(self.db_path, new_fb, True)
        set_job_company_feedback(self.db_path, old_fb, "OLD_FEEDBACK_MARKER")
        set_job_company_feedback(self.db_path, new_fb, "NEW_FEEDBACK_MARKER")
        _set_job_updated_at(self.db_path, old_fb, datetime(2026, 1, 20, tzinfo=timezone.utc))
        _set_job_updated_at(self.db_path, new_fb, datetime(2026, 2, 5, tzinfo=timezone.utc))

        llm = _mock_llm("Accepted portrait")
        result = bp.prepare_update("portrait", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior portrait", prompt)
        self.assertIn("Senior Python engineer", prompt)  # CV
        self.assertIn("python", prompt.lower())  # Have
        self.assertIn("docker", prompt.lower())  # Want
        self.assertIn("NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn("OLD_FEEDBACK_MARKER", prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("portrait", profile, "Accepted portrait")
        self.assertEqual(bp.load_block_text("portrait", profile), "Accepted portrait")
        self.assertGreater(bp.last_generated_day("portrait", profile), d)
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0003_s3_conflict_portrait_generate_full_corpus_no_preserve(self):
        """ADR-0003 S3 Conflict: Portrait Generate full corpus; no preserve-prior; voice unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 2, 1)
        _write(self.portrait_path, "Prior portrait")
        bp.set_last_generated_day("portrait", profile, d)
        bp.save_block_text("voice:da", profile, "Voice stays")
        fb = _insert_applied(self.db_path, "https://example.com/p-gen-fb")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, "PORTRAIT_GEN_FB")
        llm = _mock_llm("Fresh portrait")
        result = bp.prepare_generate("portrait", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt)  # full CV
        self.assertIn("python", prompt.lower())  # all Have
        self.assertIn("docker", prompt.lower())  # all Want
        self.assertIn("PORTRAIT_GEN_FB", prompt)  # full corpus includes feedback
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("portrait", profile, "Fresh portrait")
        self.assertEqual(bp.load_block_text("portrait", profile), "Fresh portrait")
        self.assertGreater(
            bp.last_generated_day("portrait", profile),
            d,
            msg="ADR-0003 S3 Conflict: accept must set/update last-generated date",
        )
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0003_s3_failure_decline_leaves_portrait_and_date(self):
        """ADR-0003 S3 Failure that matters: decline leaves committed Portrait + date."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 2, 1)
        _write(self.portrait_path, "Committed portrait")
        bp.set_last_generated_day("portrait", profile, d)
        llm = _mock_llm("Draft")
        bp.prepare_generate("portrait", self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text("portrait", profile), "Committed portrait")
        self.assertEqual(bp.last_generated_day("portrait", profile), d)

    def test_adr0003_s3_empty_portrait_update_gated(self):
        """ADR-0003 S3 Empty: no last-generated → Update disabled + hint; Generate available."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = bp.chrome_state("portrait", profile, textarea="")
        self.assertFalse(chrome["update_enabled"])
        self.assertEqual(chrome["update_hint"], UPDATE_HINT)
        self.assertTrue(chrome["generate_enabled"])


# ---------------------------------------------------------------------------
# S4 — Reflection + chrome independence
# ---------------------------------------------------------------------------


class Adr0003S4ReflectionAndIndependenceTest(_Adr0003Case):
    def test_adr0003_s4_success_reflection_update(self):
        """ADR-0003 S4 Success: Reflection Update CV+skills+day feedback; preserve; others unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 3, 1)
        bp.save_block_text("reflection", profile, "Prior reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "Portrait stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        old_fb = _insert_applied(self.db_path, "https://example.com/r-old")
        new_fb = _insert_applied(self.db_path, "https://example.com/r-new", company="Beta")
        set_job_interview_stopped(self.db_path, old_fb, True)
        set_job_interview_stopped(self.db_path, new_fb, True)
        set_job_company_feedback(self.db_path, old_fb, "REF_OLD_FB")
        set_job_company_feedback(self.db_path, new_fb, "REF_NEW_FB")
        _set_job_updated_at(self.db_path, old_fb, datetime(2026, 2, 1, tzinfo=timezone.utc))
        _set_job_updated_at(self.db_path, new_fb, datetime(2026, 3, 5, tzinfo=timezone.utc))

        llm = _mock_llm("Accepted reflection")
        result = bp.prepare_update("reflection", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior reflection", prompt)
        self.assertIn("Senior Python engineer", prompt)  # full CV
        self.assertIn("python", prompt.lower())  # all Have
        self.assertIn("docker", prompt.lower())  # all Want
        self.assertIn("REF_NEW_FB", prompt)
        self.assertNotIn("REF_OLD_FB", prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, "Accepted reflection")
        self.assertEqual(bp.load_block_text("reflection", profile), "Accepted reflection")
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        self.assertEqual(bp.load_block_text("portrait", profile), "Portrait stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0003_s4_conflict_reflection_generate(self):
        """ADR-0003 S4 Conflict: Reflection Generate full corpus; no preserve; others unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 3, 1)
        bp.save_block_text("reflection", profile, "Prior reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "Portrait stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        fb = _insert_applied(self.db_path, "https://example.com/r-gen-fb")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, "REF_GEN_FB")
        llm = _mock_llm("Fresh reflection")
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt)  # full Reflection corpus: CV
        self.assertIn("python", prompt.lower())  # Have
        self.assertIn("docker", prompt.lower())  # Want
        self.assertIn("REF_GEN_FB", prompt)  # feedback in full corpus
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, "Fresh reflection")
        self.assertEqual(bp.load_block_text("reflection", profile), "Fresh reflection")
        self.assertGreater(
            bp.last_generated_day("reflection", profile),
            d,
            msg="ADR-0003 S4 Conflict: accept must set/update last-generated date",
        )
        self.assertEqual(bp.load_block_text("portrait", profile), "Portrait stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0003_s4_empty_reflection_update_gated(self):
        """ADR-0003 S4 Empty: Reflection without last-generated → Update disabled + hint."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = bp.chrome_state("reflection", profile, textarea="")
        self.assertFalse(chrome["update_enabled"])
        self.assertEqual(chrome["update_hint"], UPDATE_HINT)
        self.assertTrue(chrome["generate_enabled"])

    def test_adr0003_s4_conflict_l1_accept_leaves_l2(self):
        """ADR-0003 S4 Conflict: L1 accept updates only L1; L2 chrome not invoked."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        bp.save_block_text("voice:da", profile, "Danish committed")
        bp.save_block_text("voice:uk", profile, "Ukrainian committed")
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        bp.set_last_generated_day("voice:uk", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/l1")
        _force_cover_letter(self.db_path, job, "Dansk tekst til stemme")
        llm = _mock_llm("New Danish only")
        with patch.object(bp, "prepare_update", wraps=bp.prepare_update) as wrapped:
            result = bp.prepare_update("voice:da", self.db_path, profile, llm)
            self.assertIn("diff-line", result["diff_html"])
            # L2 prepare must not have been called
            for call in wrapped.call_args_list:
                self.assertNotEqual(call.args[0] if call.args else call.kwargs.get("block_id"), "voice:uk")
        bp.accept_block("voice:da", profile, "New Danish only")
        self.assertEqual(bp.load_block_text("voice:da", profile), "New Danish only")
        self.assertEqual(bp.load_block_text("voice:uk", profile), "Ukrainian committed")

    def test_adr0003_s4_failure_l1_decline_leaves_both(self):
        """ADR-0003 S4 Failure that matters: L1 decline leaves L1 and L2 committed."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        bp.save_block_text("voice:da", profile, "Danish committed")
        bp.save_block_text("voice:uk", profile, "Ukrainian committed")
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/l1-decline")
        _force_cover_letter(self.db_path, job, "Dansk tekst")
        llm = _mock_llm("Draft DA")
        bp.prepare_generate("voice:da", self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text("voice:da", profile), "Danish committed")
        self.assertEqual(bp.load_block_text("voice:uk", profile), "Ukrainian committed")


# ---------------------------------------------------------------------------
# S5 — Voice languages, letter detection, insufficient placeholder
# ---------------------------------------------------------------------------


class Adr0003S5VoiceLanguagesDetectionTest(_Adr0003Case):
    def test_adr0003_s5_success_insufficient_shows_sorry_placeholder(self):
        """ADR-0003 S5 Success: insufficient voice → sorry placeholder; visible/editable/copyable."""
        profile = self._profile("da")
        bp = _bootstrap()
        # No usable letters → Update/Generate yields the sorry placeholder in the draft/textarea.
        llm = _mock_llm("should-not-matter")
        result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        self.assertEqual(
            result["draft"],
            SORRY,
            msg="ADR-0003 S5: draft/textarea from Generate must hold the sorry placeholder",
        )
        chrome = bp.chrome_state("voice:da", profile, textarea=result["draft"])
        self.assertEqual(chrome["copy_text"], result["draft"])
        self.assertEqual(chrome["copy_text"], SORRY)
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))

    def test_adr0003_s5_empty_letter_language_from_text_not_jd(self):
        """ADR-0003 S5 Empty: JD language A, letter detects as B → letter treated as B."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        letter = "Jeg er en erfaren udvikler med fokus på API-design og samarbejde."
        with patch(
            "spejder.managers.language_manager.detection._get_language_checker_detector"
        ) as mock_det:
            detector = MagicMock()
            detector.predict.return_value = (["__label__da"], [0.95])
            mock_det.return_value = detector
            lang = bp.letter_language_for_voice(
                letter,
                profile,
                job_description_language="uk",
            )
        self.assertEqual(lang, "da")

    def test_adr0003_s5_failure_no_manual_per_letter_language_label(self):
        """ADR-0003 S5 Failure that matters: no manual per-letter language label available."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        self.assertNotRegex(
            html,
            r"(?i)letter[-_ ]language|cover[-_ ]letter[-_ ]lang|manual[-_ ]language|data-letter-lang|setLetterLanguage",
            msg="ADR-0003 S5: no manual per-letter language label is available",
        )

    def test_adr0003_s5_conflict_out_of_set_or_low_confidence_excluded(self):
        """ADR-0003 S5 Conflict: out-of-set / low-confidence → no new voice lang; excluded from mining."""
        profile = self._profile("da")
        bp = _bootstrap()
        self.assertEqual(bp.configured_voice_languages(profile), ["en", "da"])
        with patch(
            "spejder.managers.language_manager.detection._get_language_checker_detector"
        ) as mock_det:
            detector = MagicMock()
            # Out-of-set French
            detector.predict.return_value = (["__label__fr"], [0.99])
            mock_det.return_value = detector
            self.assertIsNone(
                bp.letter_language_for_voice("Bonjour je suis développeur", profile)
            )
            # Low-confidence Danish
            detector.predict.return_value = (["__label__da"], [0.4])
            self.assertIsNone(
                bp.letter_language_for_voice("Noget dansk tekst her", profile)
            )
        langs = bp.configured_voice_languages(profile)
        self.assertEqual(langs, ["en", "da"])
        self.assertNotIn("fr", langs)
        html = _render_portrait_page(self.tmpdir, profile)
        panel = html[html.index('id="panel-portrait"') :]
        self.assertNotRegex(panel, r'(?i)data-block=["\']voice:fr["\']')


# ---------------------------------------------------------------------------
# S6 — Mining strips employer-bound content
# ---------------------------------------------------------------------------


class Adr0003S6MiningExclusionsTest(_Adr0003Case):
    def test_adr0003_s6_success_draft_excludes_employer_role_contact(self):
        """ADR-0003 S6 Success: draft must not contain employer E, role fact R, or contact C."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/mine", company="EvilCorpE")
        letter = (
            "Dear EvilCorpE hiring team, I want the Staff Widgeteer role R-FACT. "
            "Call me at contact@example-c.test. I structure letters with a clear opening "
            "and a confident close about collaboration."
        )
        _force_cover_letter(self.db_path, job, letter)

        def _generate(prompt, max_tokens=0, **_kwargs):
            # Model would echo mined material if present; strip must remove E/R/C first.
            return "I open clearly and close with confident collaboration."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        with _patch_confident_detector("da"):
            result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            self.assertNotIn(token, prompt)
            self.assertNotIn(token, result["draft"])

    def test_adr0003_s6_failure_insufficient_after_strip_uses_sorry(self):
        """ADR-0003 S6 Failure that matters: after strip nothing usable → sorry; no E/R/C; still usable."""
        profile = self._profile("da")
        bp = _bootstrap()
        job = _insert_applied(self.db_path, "https://example.com/strip-only", company="EvilCorpE")
        letter = "EvilCorpE only. Role R-FACT. Email contact@example-c.test."
        _force_cover_letter(self.db_path, job, letter)
        llm = _mock_llm("should not invent style")
        result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertEqual(draft, SORRY)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            self.assertNotIn(token, draft)
        chrome = bp.chrome_state("voice:da", profile, textarea=draft)
        self.assertEqual(chrome["copy_text"], SORRY)
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))


# ---------------------------------------------------------------------------
# S7 — Day windows, date bump, Update gate, busy, failure
# ---------------------------------------------------------------------------


class Adr0003S7DayWindowsBusyFailureTest(_Adr0003Case):
    def test_adr0003_s7_success_update_includes_only_on_or_after_d(self):
        """ADR-0003 S7 Success: Voice Update includes only on/after-D letters + preserve."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Prior voice")
        bp.set_last_generated_day("voice:da", profile, d)
        before = _insert_applied(self.db_path, "https://example.com/s7-before")
        after = _insert_applied(self.db_path, "https://example.com/s7-after", company="Beta")
        _force_cover_letter(
            self.db_path,
            before,
            "BEFORE_D_LETTER",
            datetime(2026, 4, 1, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            "ON_OR_AFTER_D_LETTER",
            datetime(2026, 4, 10, 15, 0, tzinfo=timezone.utc),
        )
        llm = _mock_llm("Updated")
        with _patch_confident_detector("da"):
            bp.prepare_update("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior voice", prompt)
        self.assertIn("ON_OR_AFTER_D_LETTER", prompt)
        self.assertNotIn("BEFORE_D_LETTER", prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")

    def test_adr0003_s7_conflict_generate_includes_before_d_and_bumps_date(self):
        """ADR-0003 S7 Conflict: Generate includes before-D; no preserve; accept bumps date."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Prior voice")
        bp.set_last_generated_day("voice:da", profile, d)
        before = _insert_applied(self.db_path, "https://example.com/s7g-before")
        after = _insert_applied(self.db_path, "https://example.com/s7g-after", company="Beta")
        _force_cover_letter(
            self.db_path,
            before,
            "BEFORE_D_LETTER",
            datetime(2026, 4, 1, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            "ON_OR_AFTER_D_LETTER",
            datetime(2026, 4, 12, tzinfo=timezone.utc),
        )
        llm = _mock_llm("Generated voice")
        with _patch_confident_detector("da"):
            result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("BEFORE_D_LETTER", prompt)
        self.assertIn("ON_OR_AFTER_D_LETTER", prompt)
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("voice:da", profile, "Generated voice")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Generated voice")
        self.assertGreater(bp.last_generated_day("voice:da", profile), d)

    def test_adr0003_s7_conflict_resaving_letter_rebrings_into_update_window(self):
        """ADR-0003 S7 Conflict: re-saving a before-D letter bumps job last-mod → included in Update."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Prior voice")
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/s7-resave")
        _force_cover_letter(
            self.db_path,
            job,
            "OLD_WINDOW_LETTER",
            datetime(2026, 4, 1, tzinfo=timezone.utc),
        )
        # Product path: edit + save must bump job last-mod into the Update window.
        self.assertTrue(
            hasattr(bp, "save_cover_letter_text"),
            "ADR-0003: cover letter must remain editable after save "
            "(bootstrap_blocks.save_cover_letter_text)",
        )
        bp.save_cover_letter_text(self.db_path, job, "OLD_WINDOW_LETTER edited")
        llm = _mock_llm("Updated")
        with _patch_confident_detector("da"):
            bp.prepare_update("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("OLD_WINDOW_LETTER", prompt)

    def test_adr0003_s7_empty_save_alone_does_not_bump_date(self):
        """ADR-0003 S7 Empty: Save alone updates file; last-generated date remains D."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Prior voice")
        bp.set_last_generated_day("voice:da", profile, d)
        bp.save_block_text("voice:da", profile, "Hand-edited voice")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Hand-edited voice")
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)

    def test_adr0003_s7_failure_concurrent_update_generate_refused(self):
        """ADR-0003 S7 Failure that matters: concurrent Update/Generate on busy voice L refused; others usable."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/busy")
        _force_cover_letter(self.db_path, job, "Dansk brev til busy test")

        started = threading.Event()
        release = threading.Event()

        def _slow_generate(prompt, max_tokens=0, **_kwargs):
            started.set()
            release.wait(timeout=5)
            return "Slow draft"

        llm_slow = MagicMock()
        llm_slow.generate.side_effect = _slow_generate
        errors: list[BaseException] = []

        def _run_first():
            try:
                bp.prepare_update("voice:da", self.db_path, profile, llm_slow)
            except BaseException as exc:  # noqa: BLE001 — collect for assertion
                errors.append(exc)

        with _patch_confident_detector("da"):
            thread = threading.Thread(target=_run_first)
            thread.start()
            self.assertTrue(started.wait(timeout=5))
            llm_fast = _mock_llm("Concurrent")
            with self.assertRaises(Exception) as ctx:
                bp.prepare_generate("voice:da", self.db_path, profile, llm_fast)
            release.set()
            thread.join(timeout=5)
            self.assertFalse(errors, msg=f"first call should succeed: {errors}")
            # Observable busy/conflict (type name or message)
            self.assertRegex(str(ctx.exception).lower(), r"busy|conflict|in progress|locked")
            # Other block still usable
            llm_other = _mock_llm("UK ok")
            other = bp.prepare_generate("voice:uk", self.db_path, profile, llm_other)
            self.assertIn("draft", other)

    def test_adr0003_s7_second_try_model_failure_keeps_saved_no_date_bump(self):
        """ADR-0003 S7 Second try: model failure keeps saved non-placeholder; error; date unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Saved custom voice")
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/fail")
        _force_cover_letter(self.db_path, job, "Dansk brev med tone")
        llm = MagicMock()
        llm.generate.side_effect = RuntimeError("model exploded")
        with _patch_confident_detector("da"):
            with self.assertRaises(Exception) as ctx:
                bp.prepare_update("voice:da", self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text("voice:da", profile), "Saved custom voice")
        self.assertNotEqual(bp.load_block_text("voice:da", profile), SORRY)
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        # Error must be observable on that block (exception message or returned error field)
        err = str(ctx.exception).lower()
        self.assertTrue(err, "ADR-0003: model failure must surface an error on the block")


if __name__ == "__main__":
    unittest.main()
