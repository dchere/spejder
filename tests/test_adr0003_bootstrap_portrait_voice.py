"""ADR-0003 use-case tests: remaining Voice bootstrap scenarios.

ADR-0003 S1, S3, and S4 are superseded by ADR-0006; those tests live in
`test_adr0006_self_introduction_and_reflection.py`. This module keeps S2, S5,
S6, and S7 (Voice Update/Generate, detection, mining, day-window/busy/failure).

Voice insufficiency (S5/S6) is status-only: canonical sorry string is never
body/textarea content and is never persisted as Voice content.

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


def _status_text(result: dict | None = None, chrome: dict | None = None) -> str:
    """Operator-visible status for a voice block (prepare payload and/or chrome)."""
    parts: list[str] = []
    for source in (result or {}, chrome or {}):
        for key in (
            "status",
            "status_message",
            "status_text",
            "chrome_status",
            "shared_status",
            "message",
            "soft_note",
            "error",
        ):
            value = source.get(key)
            if value:
                parts.append(str(value))
    return "\n".join(parts)


def _voice_card_html(page_html: str, lang: str = "da") -> str:
    """Portrait-page article HTML for voice:{lang}."""
    match = re.search(
        rf'<article\b[^>]*\bdata-block=["\']voice:{re.escape(lang)}["\'][^>]*>.*?</article>',
        page_html,
        flags=re.I | re.S,
    )
    if not match:
        # Fallback: slice from data-block through next article/end of panel.
        marker = f'data-block="voice:{lang}"'
        start = page_html.find(marker)
        if start < 0:
            start = page_html.lower().find(f'data-block="voice:{lang}"'.lower())
        if start < 0:
            raise AssertionError(f"ADR-0003: missing voice:{lang} card on Portrait page")
        tail = page_html[start:]
        next_art = re.search(r"</article>", tail, flags=re.I)
        return tail[: next_art.end()] if next_art else tail
    return match.group(0)


def _textarea_body_from_card(card_html: str) -> str:
    match = re.search(r"<textarea\b[^>]*>(.*?)</textarea>", card_html, flags=re.I | re.S)
    if not match:
        raise AssertionError("ADR-0003: voice card missing textarea")
    return match.group(1)


def _block_status_from_card(card_html: str) -> str:
    match = re.search(
        r'<span\b[^>]*\bclass="[^"]*\b(?:portrait-status|block-status)\b[^"]*"[^>]*>(.*?)</span>',
        card_html,
        flags=re.I | re.S,
    )
    return match.group(1).strip() if match else ""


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
class Adr0003S5VoiceLanguagesDetectionTest(_Adr0003Case):
    def test_adr0003_s5_empty_open_never_attempted_body_and_status_without_sorry(self):
        """ADR-0003 S5 Empty: open never-attempted / empty committed → empty body; sorry not in body or status; Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        # Never generated / never attempted: no Generate or Update attempt; committed empty.
        self.assertEqual(bp.load_block_text("voice:da", profile), "")
        self.assertIsNone(bp.last_generated_day("voice:da", profile))

        body = bp.display_block_text("voice:da", profile)
        self.assertEqual(
            body,
            "",
            msg="ADR-0003 S5 Empty: textarea/body content is empty on open",
        )
        self.assertNotIn(SORRY, body)

        html = _render_portrait_page(self.tmpdir, profile)
        card = _voice_card_html(html, "da")
        textarea_body = _textarea_body_from_card(card)
        self.assertEqual(
            textarea_body.strip(),
            "",
            msg="ADR-0003 S5 Empty: Portrait-page textarea is empty",
        )
        self.assertNotIn(SORRY, textarea_body)
        status_on_open = _block_status_from_card(card)
        self.assertNotIn(
            SORRY,
            status_on_open,
            msg="ADR-0003 S5 Empty: canonical sorry is not shown in that block’s status on open",
        )
        chrome = bp.chrome_state("voice:da", profile, textarea=body)
        self.assertNotIn(SORRY, _status_text(chrome=chrome))
        self.assertFalse(
            chrome["save_enabled"],
            msg="ADR-0003 S5 Empty: Save is disabled for empty never-attempted voice",
        )
        self.assertEqual(chrome["copy_text"], "")
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))

    def test_adr0003_s5_empty_generate_insufficient_body_empty_status_sorry(self):
        """ADR-0003 S5 Empty: Generate insufficient → body empty (≠ sorry); status shows sorry; no persist; date unchanged; Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        committed_before = "Prior non-empty Danish voice"
        bp.save_block_text("voice:da", profile, committed_before)
        d = date(2026, 3, 1)
        bp.set_last_generated_day("voice:da", profile, d)
        # Applicable letter set empty → insufficient Generate.
        llm = _mock_llm("should-not-matter")
        result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertEqual(
            draft,
            "",
            msg="ADR-0003 S5 Empty: Generate insufficient → draft/body is empty (not the sorry string)",
        )
        self.assertNotEqual(draft, SORRY)
        self.assertNotIn(SORRY, draft)
        status = _status_text(result=result)
        self.assertEqual(
            status.strip(),
            SORRY,
            msg="ADR-0003 S5 Empty: status message shows the canonical sorry string",
        )
        self.assertEqual(
            bp.load_block_text("voice:da", profile),
            committed_before,
            msg="ADR-0003 S5 Empty: empty/sorry-as-content are not persisted as committed content",
        )
        self.assertNotEqual(bp.load_block_text("voice:da", profile), "")
        self.assertNotEqual(bp.load_block_text("voice:da", profile), SORRY)
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        chrome = bp.chrome_state("voice:da", profile, textarea=draft)
        self.assertFalse(chrome["save_enabled"])
        self.assertEqual(chrome["copy_text"], "")
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))

    def test_adr0003_s5_conflict_update_insufficient_keeps_base_status_sorry(self):
        """ADR-0003 S5 Conflict: Update insufficient → body stays base B; status sorry; committed B; date D; Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        base_b = "Committed base voice B"
        d = date(2026, 3, 15)
        bp.save_block_text("voice:da", profile, base_b)
        bp.set_last_generated_day("voice:da", profile, d)
        # Update enabled (date D set); applicable Update letter set empty → nothing usable.
        llm = _mock_llm("should-not-matter")
        result = bp.prepare_update("voice:da", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertEqual(
            draft,
            base_b,
            msg="ADR-0003 S5 Conflict: body remains base B (not empty, not sorry)",
        )
        self.assertNotEqual(draft, "")
        self.assertNotEqual(draft, SORRY)
        self.assertNotIn(SORRY, draft)
        status = _status_text(result=result)
        self.assertEqual(
            status.strip(),
            SORRY,
            msg="ADR-0003 S5 Conflict: status shows the canonical sorry string",
        )
        self.assertEqual(bp.load_block_text("voice:da", profile), base_b)
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        chrome = bp.chrome_state("voice:da", profile, textarea=draft)
        self.assertFalse(chrome["save_enabled"])
        self.assertEqual(chrome["copy_text"], base_b)
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))

    def test_adr0003_s5_success_letter_language_from_text_not_jd(self):
        """ADR-0003 S5 Success: JD language A, letter detects as B → letter treated as B."""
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

    def test_adr0003_s6_empty_generate_after_strip_body_empty_status_sorry(self):
        """ADR-0003 S6 Empty: Generate after strip nothing usable → empty body; status sorry; no E/R/C invent; Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        committed_before = "Prior voice before strip-empty Generate"
        bp.save_block_text("voice:da", profile, committed_before)
        d = date(2026, 2, 1)
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/strip-only", company="EvilCorpE")
        # Employer E / role R / contact C only — after strip nothing usable remains.
        letter = "EvilCorpE. Role R-FACT. contact@example-c.test."
        _force_cover_letter(self.db_path, job, letter)
        llm = _mock_llm("should not invent style")
        with _patch_confident_detector("da"):
            result = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertEqual(
            draft,
            "",
            msg="ADR-0003 S6 Empty: Generate after strip → draft/body is empty (not the sorry string)",
        )
        self.assertNotEqual(draft, SORRY)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            self.assertNotIn(token, draft)
        status = _status_text(result=result)
        self.assertEqual(
            status.strip(),
            SORRY,
            msg="ADR-0003 S6 Empty: status shows the canonical sorry string",
        )
        self.assertEqual(bp.load_block_text("voice:da", profile), committed_before)
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        chrome = bp.chrome_state("voice:da", profile, textarea=draft)
        self.assertFalse(chrome["save_enabled"])
        self.assertEqual(chrome["copy_text"], "")
        self.assertTrue(chrome.get("visible", True))
        self.assertTrue(chrome.get("editable", True))

    def test_adr0003_s6_conflict_update_after_strip_keeps_base_status_sorry(self):
        """ADR-0003 S6 Conflict: Update after strip nothing usable → keep base B; status sorry; date D; Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        base_b = "Committed base voice B after strip"
        d = date(2026, 2, 10)
        bp.save_block_text("voice:da", profile, base_b)
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/strip-update", company="EvilCorpE")
        letter = "EvilCorpE. Role R-FACT. contact@example-c.test."
        _force_cover_letter(
            self.db_path,
            job,
            letter,
            datetime(2026, 2, 12, tzinfo=timezone.utc),
        )
        llm = _mock_llm("should not invent style")
        with _patch_confident_detector("da"):
            result = bp.prepare_update("voice:da", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertEqual(
            draft,
            base_b,
            msg="ADR-0003 S6 Conflict: body remains base B (Decision 11 Update keep base)",
        )
        self.assertNotEqual(draft, SORRY)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            # Must not invent E/R/C style into the body when keeping base.
            if token not in base_b:
                self.assertNotIn(token, draft)
        status = _status_text(result=result)
        self.assertEqual(
            status.strip(),
            SORRY,
            msg="ADR-0003 S6 Conflict: status shows the canonical sorry string",
        )
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        chrome = bp.chrome_state("voice:da", profile, textarea=draft)
        self.assertFalse(chrome["save_enabled"])
        self.assertEqual(chrome["copy_text"], base_b)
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

    def test_adr0003_s7_second_try_model_failure_keeps_saved_sorry_not_in_body(self):
        """ADR-0003 S7 Second try: model failure keeps saved body unchanged; sorry not in body; error; date unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 4, 10)
        saved = "Saved custom voice"
        bp.save_block_text("voice:da", profile, saved)
        bp.set_last_generated_day("voice:da", profile, d)
        job = _insert_applied(self.db_path, "https://example.com/fail")
        _force_cover_letter(self.db_path, job, "Dansk brev med tone")
        llm = MagicMock()
        llm.generate.side_effect = RuntimeError("model exploded")
        with _patch_confident_detector("da"):
            with self.assertRaises(Exception) as ctx:
                bp.prepare_update("voice:da", self.db_path, profile, llm)
        body = bp.load_block_text("voice:da", profile)
        self.assertEqual(body, saved)
        self.assertNotIn(
            SORRY,
            body,
            msg="ADR-0003 S7 Second try: sorry/insufficient string is not written into the body",
        )
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)
        # Error must be observable on that block (exception message or returned error field)
        err = str(ctx.exception).lower()
        self.assertTrue(err, "ADR-0003: model failure must surface an error on the block")


if __name__ == "__main__":
    unittest.main()
