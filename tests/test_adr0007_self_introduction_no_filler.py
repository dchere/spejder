"""ADR-0007 use-case tests: Self-introduction hard fail vs input-slice skip; no filler.

Supersedes ADR-0006 S2 scenario tests (removed from
`test_adr0006_self_introduction_and_reflection.py`).

Integration / scenario tests only. Production seams expected via
`spejder.workflows.bootstrap_blocks`. Missing seams fail as AssertionError
(not collection errors).
"""

from __future__ import annotations

import importlib
import os
import tempfile
import threading
import unittest
from datetime import date, datetime, timezone
from unittest.mock import MagicMock

from spejder.config import AppConfig
from spejder.db import (
    ensure_db,
    set_job_applied,
    set_job_company_feedback,
    set_job_interview_stopped,
    upsert_job,
)
from spejder.db.connection import _connect

UPDATE_HINT = "Generate once first."
SI_BLOCK = "portrait"
# CR-named invented success prose that must never be shown/saved as a draft.
KNOWN_FILLER_SUCCESS_PROSE = (
    "I work broadly across roles and collaborate with teams."
)
PERSON_TRUTH_P = "PERSON_TRUTH_P"
CONFLICT_CLAIM_Q = "CONFLICT_CLAIM_Q"
EMPLOYER_E = "EmployerEvilE"
ROLE_STRING_R = "ROLE_STRING_R"
CONTACT_C = "contact-c@example-c.test"
RAW_LETTER_ONLY = "RAW_LETTER_BODY_ONLY_MARKER"
ACCENT_ON_OR_AFTER = "ACCENT_ON_OR_AFTER_MARKER"
ACCENT_BEFORE = "ACCENT_BEFORE_D_MARKER"


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0007: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _profile_with_langs(*langs: str, portrait_path: str = "") -> AppConfig:
    kwargs: dict = {
        "user_skills": ["python", PERSON_TRUTH_P],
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


def _mock_llm(return_text: str = "Draft line"):
    llm = MagicMock()
    llm.generate.return_value = return_text
    return llm


def _assert_no_filler_shown_or_saved(testcase: unittest.TestCase, bp, profile, draft: str) -> None:
    testcase.assertNotIn(
        KNOWN_FILLER_SUCCESS_PROSE,
        draft,
        msg="ADR-0007: known filler must not be shown as draft",
    )
    saved = bp.load_block_text(SI_BLOCK, profile)
    testcase.assertNotIn(
        KNOWN_FILLER_SUCCESS_PROSE,
        saved,
        msg="ADR-0007: known filler must not be saved",
    )
    testcase.assertNotEqual(saved, KNOWN_FILLER_SUCCESS_PROSE)


class _Adr0007Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        ensure_db(self.db_path)
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        _write(
            self.cv_path,
            f"Senior Python engineer. {PERSON_TRUTH_P} collaborates on APIs.",
        )

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str) -> AppConfig:
        profile = _profile_with_langs(*langs, portrait_path=self.portrait_path)
        profile.default_cv_path = self.cv_path
        return profile

    def _prompt(self, llm: MagicMock) -> str:
        self.assertTrue(llm.generate.called, "ADR-0007: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))

    def _seed_si_corpus_with_accents_and_excluded(
        self, profile: AppConfig, d: date
    ) -> None:
        """CV/Have already on profile; add Want, feedback, raw letters, day-split accents."""
        before = _insert_applied(self.db_path, "https://example.com/si-before", company="BeforeCo")
        after = _insert_applied(self.db_path, "https://example.com/si-after", company="AfterCo")
        letter_before = (
            f"Dear Hiring Manager at {EMPLOYER_E},\n"
            f"{RAW_LETTER_ONLY} {ACCENT_BEFORE}\n"
            f"I am {CONFLICT_CLAIM_Q} applying for {ROLE_STRING_R}. "
            f"Email {CONTACT_C}."
        )
        letter_after = (
            f"Dear Hiring Manager at {EMPLOYER_E},\n"
            f"{RAW_LETTER_ONLY} {ACCENT_ON_OR_AFTER}\n"
            f"I am {CONFLICT_CLAIM_Q} applying for {ROLE_STRING_R}. "
            f"Email {CONTACT_C}."
        )
        _force_cover_letter(
            self.db_path,
            before,
            letter_before,
            datetime(d.year, d.month, max(1, d.day - 5), 12, 0, tzinfo=timezone.utc)
            if d.day > 5
            else datetime(d.year, d.month, 1, 12, 0, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            letter_after,
            datetime(d.year, d.month, d.day, 15, 0, tzinfo=timezone.utc),
        )
        old_fb = _insert_applied(self.db_path, "https://example.com/si-fb-old")
        new_fb = _insert_applied(self.db_path, "https://example.com/si-fb-new", company="Beta")
        set_job_interview_stopped(self.db_path, old_fb, True)
        set_job_interview_stopped(self.db_path, new_fb, True)
        set_job_company_feedback(self.db_path, old_fb, "SI_OLD_FEEDBACK_MARKER")
        set_job_company_feedback(self.db_path, new_fb, "SI_NEW_FEEDBACK_MARKER")
        _set_job_updated_at(
            self.db_path, old_fb, datetime(d.year, d.month, 1, tzinfo=timezone.utc)
        )
        _set_job_updated_at(
            self.db_path,
            new_fb,
            datetime(d.year, d.month, d.day, 16, 0, tzinfo=timezone.utc),
        )
        del profile

    def _seed_excluded_sources_without_accents(self, d: date) -> None:
        """Want/feedback/raw-like markers present; letter accents empty/invalid as a slice."""
        job = _insert_applied(self.db_path, "https://example.com/si-no-accent", company="NoAccentCo")
        # Invalid accent slice: cover letter that strips to empty after processing.
        _force_cover_letter(
            self.db_path,
            job,
            f"Dear Hiring Manager at {EMPLOYER_E},\nEmail {CONTACT_C}.\n",
            datetime(d.year, d.month, d.day, 12, 0, tzinfo=timezone.utc),
        )
        fb = _insert_applied(self.db_path, "https://example.com/si-fb-only", company="FbCo")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, "SI_NEW_FEEDBACK_MARKER")
        _set_job_updated_at(
            self.db_path, fb, datetime(d.year, d.month, d.day, 16, 0, tzinfo=timezone.utc)
        )


# ---------------------------------------------------------------------------
# S1 — Self-introduction Update vs Generate: hard fail vs slice skip; no invented prose
# ---------------------------------------------------------------------------


class Adr0007S1SelfIntroductionHardFailVsSliceSkipTest(_Adr0007Case):
    def test_adr0007_s1_success_update_day_window_no_filler(self):
        """ADR-0007 S1 Success: SI Update prior+CV+Have+day accents; no filler; bump date."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Prior self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_si_corpus_with_accents_and_excluded(profile, d)

        llm = _mock_llm("Accepted self-introduction")
        result = bp.prepare_update(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior self-introduction", prompt)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertNotIn(ACCENT_BEFORE, prompt)
        self.assertNotIn("docker", prompt.lower())
        self.assertNotIn("SI_NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn("SI_OLD_FEEDBACK_MARKER", prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")
        self.assertIn("diff-line", result["diff_html"])
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, result["draft"])
        bp.accept_block(SI_BLOCK, profile, "Accepted self-introduction")
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Accepted self-introduction")
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s1_conflict_generate_full_accents_no_filler(self):
        """ADR-0007 S1 Conflict: SI Generate full accents; no preserve; no filler; others intact."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Prior self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_si_corpus_with_accents_and_excluded(profile, d)

        llm = _mock_llm("Fresh self-introduction")
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertIn(ACCENT_BEFORE, prompt)
        self.assertNotIn("docker", prompt.lower())
        self.assertNotIn("SI_NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn("SI_OLD_FEEDBACK_MARKER", prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, result["draft"])
        bp.accept_block(SI_BLOCK, profile, "Fresh self-introduction")
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Fresh self-introduction")
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s1_empty_update_skips_invalid_accents_slice(self):
        """ADR-0007 S1 Empty: Update omits empty/invalid accents; prior+CV+Have; no filler."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Prior self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_excluded_sources_without_accents(d)

        llm = _mock_llm("Accepted without accents")
        result = bp.prepare_update(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Prior self-introduction", prompt)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertNotIn("PROCESSED LETTER ACCENTS", prompt)
        self.assertNotIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertNotIn(ACCENT_BEFORE, prompt)
        self.assertNotIn("docker", prompt.lower())
        self.assertNotIn("SI_NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        self.assertRegex(prompt, r"(?i)preserve|minimal")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block(SI_BLOCK, profile, "Accepted without accents")
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Accepted without accents")
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s1_empty_generate_skips_invalid_accents_slice(self):
        """ADR-0007 S1 Empty: Generate omits empty/invalid accents; CV+Have; no preserve; no filler."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_excluded_sources_without_accents(d)

        llm = _mock_llm("Fresh without accents")
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertNotIn("PROCESSED LETTER ACCENTS", prompt)
        self.assertNotIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertNotIn(ACCENT_BEFORE, prompt)
        self.assertNotIn("docker", prompt.lower())
        self.assertNotIn("SI_NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertNotIn("PRIOR COMMITTED SELF-INTRODUCTION", prompt)
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block(SI_BLOCK, profile, "Fresh without accents")
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Fresh without accents")
        self.assertIsNotNone(bp.last_generated_day(SI_BLOCK, profile))
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s1_empty_update_gated_until_generate_accept(self):
        """ADR-0007 S1 Empty: no last-generated → Update disabled + hint; Generate available."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = bp.chrome_state(SI_BLOCK, profile, textarea="")
        self.assertFalse(chrome["update_enabled"])
        self.assertEqual(chrome["update_hint"], UPDATE_HINT)
        self.assertTrue(chrome["generate_enabled"])

    def test_adr0007_s1_empty_save_alone_does_not_bump_date(self):
        """ADR-0007 S1 Empty: Save alone updates file; last-generated date remains D."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Prior self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text(SI_BLOCK, profile, "Hand-edited self-introduction")
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile), "Hand-edited self-introduction"
        )
        self.assertEqual(bp.last_generated_day(SI_BLOCK, profile), d)

    def test_adr0007_s1_failure_unusable_result_hard_fail_no_filler(self):
        """ADR-0007 S1 Failure: unusable SI (empty after cleanup) hard-fails; no filler; date/text unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        self._seed_excluded_sources_without_accents(date(2026, 5, 10))

        # Absent committed + absent date
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
        llm_empty = _mock_llm("")
        with self.assertRaises(Exception) as ctx_absent:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm_empty)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
        err_absent = str(ctx_absent.exception)
        self.assertTrue(err_absent, "ADR-0007: hard fail must surface an error on the block")
        self.assertRegex(err_absent.lower(), r"try again|help fix")
        self.assertNotEqual(bp.load_block_text(SI_BLOCK, profile), KNOWN_FILLER_SUCCESS_PROSE)
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, err_absent)

        # Present committed + date D; heading-only / empty after cleanup
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Saved self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        llm_heading = _mock_llm("# Staff Widgeteer\n\n")
        with self.assertRaises(Exception) as ctx_present:
            bp.prepare_update(SI_BLOCK, self.db_path, profile, llm_heading)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Saved self-introduction")
        self.assertEqual(bp.last_generated_day(SI_BLOCK, profile), d)
        err_present = str(ctx_present.exception)
        self.assertTrue(err_present, "ADR-0007: hard fail must surface an error on the block")
        self.assertRegex(err_present.lower(), r"try again|help fix")
        self.assertNotEqual(bp.load_block_text(SI_BLOCK, profile), KNOWN_FILLER_SUCCESS_PROSE)
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, bp.load_block_text(SI_BLOCK, profile))

    def test_adr0007_s1_failure_decline_leaves_committed_and_date(self):
        """ADR-0007 S1 Failure that matters: decline without accept leaves SI text + date."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Committed self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        llm = _mock_llm("Would-be draft")
        bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Committed self-introduction")
        self.assertEqual(bp.last_generated_day(SI_BLOCK, profile), d)

    def test_adr0007_s1_failure_concurrent_refused_others_usable(self):
        """ADR-0007 S1 Failure that matters: concurrent SI Update/Generate refused; others usable."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 1, 1))
        bp.set_last_generated_day("reflection", profile, date(2026, 1, 1))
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
                bp.prepare_update(SI_BLOCK, self.db_path, profile, llm_slow)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        thread = threading.Thread(target=_run_first)
        thread.start()
        self.assertTrue(started.wait(timeout=5))
        with self.assertRaises(Exception) as ctx:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, _mock_llm("Concurrent"))
        release.set()
        thread.join(timeout=5)
        self.assertFalse(errors, msg=f"first call should succeed: {errors}")
        self.assertRegex(str(ctx.exception).lower(), r"busy|conflict|in progress|locked")
        other = bp.prepare_generate("reflection", self.db_path, profile, _mock_llm("Ref ok"))
        self.assertIn("draft", other)


if __name__ == "__main__":
    unittest.main()
