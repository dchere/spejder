"""ADR-0007 use-case tests: Self-introduction hard fail vs input-slice skip; no filler.

S1: hard fail vs slice skip; no invented prose.
S2: oversized accent feed vs model context (hard-bound / mine / drop; fit refuse cues).

Supersedes ADR-0006 S2 scenario tests (removed from
`test_adr0006_self_introduction_and_reflection.py`).

Integration / scenario tests only. Production seams expected via
`spejder.workflows.bootstrap_blocks`. Missing seams fail as AssertionError
(not collection errors).
"""

from __future__ import annotations

import importlib
import os
import re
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
# ADR-0007 S1 Success/Conflict: baseline person-claim/fact F in prior Self-introduction.
BASELINE_FACT_F = "BASELINE_FACT_F_MARKER"
PERSON_TRUTH_P = "PERSON_TRUTH_P"
CONFLICT_CLAIM_Q = "CONFLICT_CLAIM_Q"
EMPLOYER_E = "EmployerEvilE"
ROLE_STRING_R = "ROLE_STRING_R"
CONTACT_C = "contact-c@example-c.test"
RAW_LETTER_ONLY = "RAW_LETTER_BODY_ONLY_MARKER"
ACCENT_ON_OR_AFTER = "ACCENT_ON_OR_AFTER_MARKER"
ACCENT_BEFORE = "ACCENT_BEFORE_D_MARKER"
CV_FULL_MARKER = "CV_FULL_CONTENT_MARKER_S2"
HAVE_SKILL_MARKER = "have_skill_marker_s2"
# Near-full letter body marker that must not survive wholesale after mine/hard-bound/drop.
OVERSIZE_ACCENT_BALLOON = "OVERSIZE_ACCENT_BALLOON_BODY_MARKER"
WANT_EXCLUDED = "want_skill_excluded_s2"
FEEDBACK_EXCLUDED = "SI_S2_FEEDBACK_EXCLUDED_MARKER"


def _approx_prompt_tokens(text: str) -> int:
    """Whitespace token count — coarse stand-in for context-window fit in tests."""
    return max(1, len((text or "").split()))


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

    def _profile(
        self,
        *langs: str,
        n_ctx: int | None = None,
        portrait_max_tokens: int | None = None,
        user_skills: list[str] | None = None,
        want: list[str] | None = None,
    ) -> AppConfig:
        profile = _profile_with_langs(*langs, portrait_path=self.portrait_path)
        profile.default_cv_path = self.cv_path
        if n_ctx is not None:
            profile.n_ctx = int(n_ctx)
        if portrait_max_tokens is not None:
            profile.portrait_max_tokens = int(portrait_max_tokens)
        if user_skills is not None:
            profile.user_skills = list(user_skills)
        if want is not None:
            profile.missing_skills_suggestions = list(want)
        return profile

    def _prompt(self, llm: MagicMock) -> str:
        self.assertTrue(llm.generate.called, "ADR-0007: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))

    def _final_write_prompt(self, llm: MagicMock) -> str:
        """Last llm.generate prompt — final Self-introduction write (after any mine calls)."""
        self.assertTrue(llm.generate.called, "ADR-0007: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))

    def _assert_prompt_fits_context(self, prompt: str, profile: AppConfig) -> None:
        budget = max(256, int(profile.portrait_max_tokens))
        used = _approx_prompt_tokens(prompt) + budget
        self.assertLessEqual(
            used,
            int(profile.n_ctx),
            msg=(
                "ADR-0007 S2: final Self-introduction write must fit n_ctx "
                f"with room for completion (used≈{used}, n_ctx={profile.n_ctx})"
            ),
        )

    def _seed_large_accent_prep_feed(
        self, *, letter_count: int = 8, balloon_words: int = 400
    ) -> int:
        """Seed many near-full cover letters; return total raw letter body chars."""
        total_chars = 0
        balloon = " ".join(
            f"{OVERSIZE_ACCENT_BALLOON}_{i}" for i in range(balloon_words)
        )
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        for i in range(letter_count):
            job = _insert_applied(
                self.db_path,
                f"https://example.com/s2-balloon-{i}",
                company=f"BalloonCo{i}",
            )
            body = (
                f"Dear Hiring Manager at {EMPLOYER_E},\n"
                f"{RAW_LETTER_ONLY} letter-{i}\n"
                f"I am {CONFLICT_CLAIM_Q} applying for {ROLE_STRING_R}. "
                f"Email {CONTACT_C}.\n"
                f"{balloon}\n"
            )
            total_chars += len(body)
            _force_cover_letter(self.db_path, job, body, when)
        return total_chars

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
        """Want/feedback present; zero non-empty cover letters before letter-accent prep (Empty a)."""
        # Applied job with no cover-letter text (empty string) — before-prep absence, not prep-empty.
        job = _insert_applied(self.db_path, "https://example.com/si-no-accent", company="NoAccentCo")
        _force_cover_letter(
            self.db_path,
            job,
            "",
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
        """ADR-0007 S1 Success: Update retains baseline F; prefer-structure instructions; no filler."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        # Reviewed structure/sectioning + baseline person-claim F (new sources do not require removing F).
        prior_si = (
            "Background\n"
            f"{BASELINE_FACT_F} is my reviewed person-truth.\n"
            "\n"
            "Experience\n"
            "I build APIs and collaborate across teams."
        )
        _write(self.portrait_path, prior_si)
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_si_corpus_with_accents_and_excluded(profile, d)

        # Large rewrite OK when SI shape holds — retain F; do not require structure identity.
        accepted = (
            f"I build APIs across teams. {BASELINE_FACT_F} is my reviewed person-truth. "
            "I collaborate widely."
        )
        llm = _mock_llm(accepted)
        result = bp.prepare_update(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        self.assertIn(prior_si.splitlines()[0], prompt)
        self.assertIn(BASELINE_FACT_F, prompt)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertNotIn(ACCENT_BEFORE, prompt)
        self.assertNotIn("docker", prompt.lower())
        self.assertNotIn("SI_NEW_FEEDBACK_MARKER", prompt)
        self.assertNotIn("SI_OLD_FEEDBACK_MARKER", prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        # Instruction block only — prefer prior structure + keep baseline F (not corpus matches).
        instruction = prompt
        for marker in (
            "CV TEXT:",
            "SKILLS I HAVE",
            "PROCESSED LETTER ACCENTS:",
            "PRIOR COMMITTED SELF-INTRODUCTION:",
        ):
            if marker in instruction:
                instruction = instruction.split(marker, 1)[0]
        self.assertRegex(
            instruction,
            r"(?i)(?:prefer|keep|preserve).{0,100}(?:structure|sectioning|section)",
            msg=(
                "ADR-0007 S1 Success: Update instructions must prefer prior "
                "reviewed structure/sectioning"
            ),
        )
        self.assertRegex(
            instruction,
            r"(?i)(?:(?:do not|don't|never)\s+omit|keep|retain|preserve).{0,120}"
            r"(?:baseline|person[- ]claims?|person[- ]truths?)",
            msg=(
                "ADR-0007 S1 Success: Update instructions must keep baseline "
                "person-claims/facts F when new sources do not require removal"
            ),
        )
        self.assertIn(
            BASELINE_FACT_F,
            result["draft"],
            msg="ADR-0007 S1 Success: accept-ready draft retains baseline fact F",
        )
        self.assertIn("diff-line", result["diff_html"])
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, result["draft"])
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), result["draft"])
        self.assertIn(BASELINE_FACT_F, bp.load_block_text(SI_BLOCK, profile))
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s1_conflict_update_omits_baseline_f_still_accept_ready(self):
        """ADR-0007 S1 Conflict: Update omits F without source cause → accept-ready; diff shows gone."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        prior_si = (
            "Background\n"
            f"{BASELINE_FACT_F} is my reviewed person-truth.\n"
            "\n"
            "Experience\n"
            "I build APIs and collaborate across teams."
        )
        _write(self.portrait_path, prior_si)
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        self._seed_si_corpus_with_accents_and_excluded(profile, d)

        # Draft omits F; new sources do not contradict F — not a hard-fail.
        draft_without_f = "I build APIs and collaborate across teams."
        llm = _mock_llm(draft_without_f)
        result = bp.prepare_update(SI_BLOCK, self.db_path, profile, llm)
        self.assertTrue(
            (result.get("draft") or "").strip(),
            msg="ADR-0007 S1 Conflict: draft that omits F without source cause stays accept-ready",
        )
        self.assertFalse(
            bool(result.get("error")),
            msg="ADR-0007 S1 Conflict: Update is not hard-failed solely for omitting F",
        )
        self.assertNotIn(
            BASELINE_FACT_F,
            result["draft"],
            msg="ADR-0007 S1 Conflict: fixture draft omits baseline fact F",
        )
        self.assertRegex(
            result["diff_html"],
            rf'diff-line-del[^>]*>[^<]*{re.escape(BASELINE_FACT_F)}',
            msg=(
                "ADR-0007 S1 Conflict: line-level prior-vs-draft diff must show "
                "baseline fact F as gone"
            ),
        )
        soft_note = " ".join(
            str(result[key])
            for key in ("soft_note", "note", "status", "fit_note", "message")
            if result.get(key)
        )
        self.assertNotRegex(
            soft_note,
            rf"(?i)(?:omit|drop|remov|gone|miss).{{0,80}}{re.escape(BASELINE_FACT_F)}"
            r"|(?:baseline|person[- ]claim|person[- ]truth).{0,60}"
            r"(?:omit|drop|remov|gone|miss)",
            msg=(
                "ADR-0007 S1 Conflict: no separate soft_note solely for omitting "
                "baseline fact F"
            ),
        )
        # Accept path remains available (no hard-fail solely for that omission).
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), result["draft"])
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)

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

    def test_adr0007_s1_empty_update_skips_accents_when_no_nonempty_letters_before_prep(self):
        """ADR-0007 S1 Empty: no non-empty letters before prep → Update omits accents; prior+CV+Have."""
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
        self.assertNotIn(
            "PROCESSED LETTER ACCENTS",
            prompt,
            msg="ADR-0007 S1 Empty: letter-accents slice omitted when no non-empty letters before prep",
        )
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

    def test_adr0007_s1_empty_generate_skips_accents_when_no_nonempty_letters_before_prep(self):
        """ADR-0007 S1 Empty: no non-empty letters before prep → Generate omits accents; CV+Have."""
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
        self.assertNotIn(
            "PROCESSED LETTER ACCENTS",
            prompt,
            msg="ADR-0007 S1 Empty: letter-accents slice omitted when no non-empty letters before prep",
        )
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


# ---------------------------------------------------------------------------
# S2 — Self-introduction Update vs Generate: oversized accent feed vs model context
# ---------------------------------------------------------------------------


class Adr0007S2SelfIntroductionContextFitTest(_Adr0007Case):
    def test_adr0007_s2_success_large_accents_hard_bound_mine_drop_write_fits(self):
        """ADR-0007 S2 Success: large accents hard-bound/mined/dropped; full CV+Have write fits."""
        bp = _bootstrap()
        d = date(2026, 5, 10)
        # Tight window so an unbounded accent feed cannot fit with completion room.
        profile = self._profile(
            "da",
            n_ctx=768,
            portrait_max_tokens=256,
            user_skills=["python", HAVE_SKILL_MARKER, PERSON_TRUTH_P],
            want=[WANT_EXCLUDED],
        )
        n_ctx_before = int(profile.n_ctx)
        _write(
            self.cv_path,
            f"Senior Python engineer. {CV_FULL_MARKER} {PERSON_TRUTH_P} collaborates on APIs.",
        )
        _write(self.portrait_path, "Prior self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        bp.save_block_text("reflection", profile, "Reflection stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        raw_accent_chars = self._seed_large_accent_prep_feed(
            letter_count=8, balloon_words=400
        )
        fb = _insert_applied(self.db_path, "https://example.com/s2-fb", company="FbCo")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, FEEDBACK_EXCLUDED)
        _set_job_updated_at(
            self.db_path, fb, datetime(2026, 5, 10, 16, 0, tzinfo=timezone.utc)
        )
        self.assertGreater(
            raw_accent_chars,
            8_000,
            msg="ADR-0007 S2: fixture must create a dominating accent prep feed",
        )

        llm = _mock_llm("Accepted after accent fit")
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        # Hard-bound before final write, and mine when the feed is large.
        # Soft note (ADR-allowed) must name that hybrid — drop-only without
        # hard-bound/mine must not pass (accents absent alone is not enough).
        soft_note = " ".join(
            str(result.get(key) or "")
            for key in ("soft_note", "note", "status", "fit_note", "message")
        )
        self.assertRegex(
            soft_note.lower(),
            r"hard[-\s]?bound|hardbound",
            msg=(
                "ADR-0007 S2 Success: accent feed must be hard-bounded before "
                "the final write (drop-only without hard-bound fails)"
            ),
        )
        self.assertRegex(
            soft_note.lower(),
            r"\bmined\b|\bmine\b",
            msg=(
                "ADR-0007 S2 Success: large accent feed must be mined "
                "(drop-only / hard-bound-without-mine fails)"
            ),
        )
        prompt = self._final_write_prompt(llm)
        self._assert_prompt_fits_context(prompt, profile)
        self.assertIn(CV_FULL_MARKER, prompt)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn(HAVE_SKILL_MARKER, prompt.lower())
        self.assertIn("python", prompt.lower())
        # After hard-bound (+ mine) and drop-if-still-oversize, near-full
        # balloon bodies must not remain as the write corpus.
        if "PROCESSED LETTER ACCENTS:" in prompt:
            accent_body = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]
            self.assertLess(
                len(accent_body),
                raw_accent_chars // 4,
                msg=(
                    "ADR-0007 S2 Success: accent section after hard-bound/mine "
                    "must not keep near-full letter bodies"
                ),
            )
        balloon_hits = prompt.count(OVERSIZE_ACCENT_BALLOON)
        self.assertLess(
            balloon_hits,
            80,
            msg=(
                "ADR-0007 S2 Success: oversize accent balloon must not pass "
                "wholesale into the final write"
            ),
        )
        self.assertNotIn(WANT_EXCLUDED, prompt.lower())
        self.assertNotIn(FEEDBACK_EXCLUDED, prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        self.assertIn("diff-line", result["diff_html"])
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, result["draft"])

        bp.accept_block(SI_BLOCK, profile, "Accepted after accent fit")
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Accepted after accent fit")
        self.assertGreater(bp.last_generated_day(SI_BLOCK, profile), d)
        _assert_no_filler_shown_or_saved(self, bp, profile, result["draft"])
        self.assertEqual(int(profile.n_ctx), n_ctx_before)
        self.assertEqual(bp.load_block_text("reflection", profile), "Reflection stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0007_s2_failure_cv_empty_refuse_letter_history_or_n_ctx_no_shorten_cv(self):
        """ADR-0007 S2 Failure: accents at zero, CV empty, Have won't fit → refuse; letter-history/n_ctx cues; no shorten-CV."""
        bp = _bootstrap()
        profile = self._profile(
            "da",
            n_ctx=512,
            portrait_max_tokens=256,
            # Have alone overflows a tiny context once accents are gone and CV is empty.
            user_skills=[
                f"have_bulk_skill_{i}_" + ("x" * 48) for i in range(400)
            ],
            want=[WANT_EXCLUDED],
        )
        n_ctx_before = int(profile.n_ctx)
        _write(self.cv_path, "")
        # Accents already empty/invalid as a slice (bounded to zero).
        self._seed_excluded_sources_without_accents(date(2026, 5, 10))
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))

        llm = _mock_llm("Should not persist")
        with self.assertRaises(Exception) as ctx:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        err = str(ctx.exception).lower()
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
        # Then: reduce letter history and/or raise n_ctx in profile settings.
        # Bare "context window" / opaque overflow without those cues must fail.
        self.assertRegex(
            err,
            r"letter history|n_ctx",
            msg=(
                "ADR-0007 S2 Failure (CV empty): error must suggest reduce "
                "letter history used for accents and/or raise n_ctx "
                "(bare context-overflow wording is not enough)"
            ),
        )
        self.assertNotRegex(
            err,
            r"shorten\s+(the\s+)?cv|shorten\s+your\s+cv",
            msg="ADR-0007 S2 Failure (CV empty): error must NOT suggest shorten CV",
        )
        self.assertEqual(int(profile.n_ctx), n_ctx_before)
        self.assertNotEqual(bp.load_block_text(SI_BLOCK, profile), KNOWN_FILLER_SUCCESS_PROSE)
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, err)

    def test_adr0007_s2_failure_cv_leftover_bulk_refuse_shorten_cv(self):
        """ADR-0007 S2 Failure: accents at zero, CV leftover bulk won't fit → refuse; shorten-CV cue."""
        bp = _bootstrap()
        d = date(2026, 5, 10)
        profile = self._profile(
            "da",
            n_ctx=512,
            portrait_max_tokens=256,
            user_skills=["python", HAVE_SKILL_MARKER],
            want=[WANT_EXCLUDED],
        )
        n_ctx_before = int(profile.n_ctx)
        huge_cv = (
            f"Senior engineer. {CV_FULL_MARKER}\n"
            + "\n".join(f"CV_BULK_LINE_{i} " + ("y" * 64) for i in range(500))
        )
        _write(self.cv_path, huge_cv)
        _write(self.portrait_path, "Saved self-introduction before refuse")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        # Accents already empty/invalid as a slice (bounded to zero).
        self._seed_excluded_sources_without_accents(d)

        llm = _mock_llm("Should not persist")
        with self.assertRaises(Exception) as ctx:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        err = str(ctx.exception).lower()
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile), "Saved self-introduction before refuse"
        )
        self.assertEqual(bp.last_generated_day(SI_BLOCK, profile), d)
        self.assertRegex(
            err,
            r"shorten\s+(the\s+)?cv|shorten\s+your\s+cv",
            msg="ADR-0007 S2 Failure (CV leftover bulk): error must suggest shorten CV",
        )
        self.assertEqual(int(profile.n_ctx), n_ctx_before)
        self.assertNotEqual(bp.load_block_text(SI_BLOCK, profile), KNOWN_FILLER_SUCCESS_PROSE)
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, err)
        self.assertNotIn(KNOWN_FILLER_SUCCESS_PROSE, bp.load_block_text(SI_BLOCK, profile))


if __name__ == "__main__":
    unittest.main()
