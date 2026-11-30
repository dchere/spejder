"""ADR-0008 use-case tests: Reflection hard fail vs input-slice skip; no invented bucket.

Supersedes ADR-0006 S5 scenario tests (removed from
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
# Known synthetic interest bucket that must never be shown/saved as Reflection success.
KNOWN_SYNTHETIC_BUCKET = "general"
KNOWN_SYNTHETIC_HEADING = "## general"


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0008: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _profile_with_langs(
    *langs: str,
    portrait_path: str = "",
    want: list[str] | None = None,
) -> AppConfig:
    kwargs: dict = {
        "user_skills": ["python"],
        "missing_skills_suggestions": list(want) if want is not None else ["docker"],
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


def _load_reflection_report(bp, profile: AppConfig) -> str:
    loader = getattr(bp, "load_reflection_report", None)
    if callable(loader):
        return str(loader(profile) or "")
    path_fn = getattr(bp, "reflection_report_path", None)
    if callable(path_fn):
        path = path_fn(profile)
        if path and os.path.isfile(path):
            with open(path, encoding="utf-8") as handle:
                return handle.read()
        return ""
    from spejder.workflows.user_portrait import portrait_file_path

    base = os.path.dirname(os.path.abspath(portrait_file_path(profile)))
    for name in (
        "reflection_report.txt",
        "reflection_analysis_report.txt",
        "reflection_technical_report.txt",
    ):
        candidate = os.path.join(base, name)
        if os.path.isfile(candidate):
            with open(candidate, encoding="utf-8") as handle:
                return handle.read()
    raise AssertionError(
        "ADR-0008: Reflection technical analysis report artifact seam missing "
        "(load_reflection_report / reflection_report_path / sibling .txt)"
    )


def _assert_no_synthetic_bucket(testcase: unittest.TestCase, *texts: str) -> None:
    for text in texts:
        blob = text or ""
        testcase.assertNotRegex(
            blob,
            rf"(?im)^\s{{0,3}}#{{1,6}}\s*{re.escape(KNOWN_SYNTHETIC_BUCKET)}\b",
            msg="ADR-0008: known synthetic heading ## general must not appear",
        )
        testcase.assertNotIn(
            KNOWN_SYNTHETIC_HEADING,
            blob,
            msg="ADR-0008: known synthetic heading ## general must not appear",
        )
        # Report-style invent: interest_area general count=…
        testcase.assertNotRegex(
            blob,
            rf"(?i)interest_area\s+{re.escape(KNOWN_SYNTHETIC_BUCKET)}\b",
            msg="ADR-0008: known synthetic interest bucket general must not appear",
        )


class _Adr0008Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        ensure_db(self.db_path)
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        _write(self.cv_path, "Senior Python engineer collaborates on APIs.")

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str, want: list[str] | None = None) -> AppConfig:
        profile = _profile_with_langs(
            *langs, portrait_path=self.portrait_path, want=want
        )
        profile.default_cv_path = self.cv_path
        return profile

    def _prompt(self, llm: MagicMock) -> str:
        self.assertTrue(llm.generate.called, "ADR-0008: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))

    def _write_prior_report(self, bp, profile: AppConfig, prior_report: str) -> None:
        path_fn = getattr(bp, "reflection_report_path", None)
        if callable(path_fn):
            _write(path_fn(profile), prior_report)
        else:
            _write(os.path.join(self.tmpdir, "reflection_report.txt"), prior_report)

    def _seed_reflection_corpus(self, d: date) -> None:
        old = _insert_applied(self.db_path, "https://example.com/ref-old", company="OldCo")
        new = _insert_applied(self.db_path, "https://example.com/ref-new", company="NewCo")
        set_job_interview_stopped(self.db_path, old, True)
        set_job_interview_stopped(self.db_path, new, True)
        set_job_company_feedback(self.db_path, old, "REF_OLD_FB interest: backends")
        set_job_company_feedback(self.db_path, new, "REF_NEW_FB interest: platforms")
        pre_d = (
            datetime(d.year, d.month, 1, tzinfo=timezone.utc)
            if d.day > 1
            else datetime(
                d.year if d.month > 1 else d.year - 1,
                d.month - 1 if d.month > 1 else 12,
                15,
                tzinfo=timezone.utc,
            )
        )
        _set_job_updated_at(self.db_path, old, pre_d)
        _set_job_updated_at(
            self.db_path,
            new,
            datetime(d.year, d.month, d.day, 12, 0, tzinfo=timezone.utc),
        )
        for link, title in (
            ("https://example.com/ref-pos-a", "Platform Engineer"),
            ("https://example.com/ref-pos-b", "Backend API Lead"),
        ):
            jid = _insert_applied(self.db_path, link, company="PosCo")
            _set_job_updated_at(
                self.db_path,
                jid,
                datetime(d.year, d.month, d.day, 14, 0, tzinfo=timezone.utc),
            )
            conn = _connect(self.db_path)
            try:
                cur = conn.cursor()
                cur.execute(
                    "UPDATE jobs SET title=?, description=? WHERE id=?",
                    (title, f"Applied position analysis seed for {title}", int(jid)),
                )
                conn.commit()
            finally:
                conn.close()


# ---------------------------------------------------------------------------
# S1 — Reflection Update vs Generate: hard fail vs slice skip; no invented bucket
# ---------------------------------------------------------------------------


class Adr0008S1ReflectionHardFailVsSliceSkipTest(_Adr0008Case):
    def test_adr0008_s1_success_update_prior_report_delta_no_general(self):
        """ADR-0008 S1 Success: Reflection Update prior+delta; multi-area visible; no general."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        prior_report = (
            "TECHNICAL ANALYSIS REPORT\n"
            "interest_area backends count=2\n"
            "interest_area platforms count=1\n"
        )
        self._write_prior_report(bp, profile, prior_report)
        bp.save_block_text("reflection", profile, "Prior visible reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)

        llm = _mock_llm("backends: 2\nplatforms: 1\n")
        result = bp.prepare_update("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*backends\b",
            msg="ADR-0008 S1 Success: backends section heading matching report",
        )
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*platforms\b",
            msg="ADR-0008 S1 Success: platforms section heading matching report",
        )
        tally_only = re.fullmatch(
            r"(?:\s*(?:backends|platforms)\s*[:=-]?\s*\d+\s*)+",
            draft,
            flags=re.I,
        )
        self.assertIsNone(
            tally_only,
            msg="ADR-0008 S1 Success: visible text must not be only a line-per-count tally dump",
        )
        _assert_no_synthetic_bucket(self, draft)
        prompt = self._prompt(llm)
        self.assertIn("interest_area", prompt.lower())
        self.assertRegex(prompt, r"(?i)backends|platforms")
        self.assertIn("REF_NEW_FB", prompt)
        self.assertNotIn(
            "REF_OLD_FB",
            prompt,
            msg="ADR-0008 S1 Success: Update input is delta since D — pre-D feedback excluded",
        )
        self.assertNotIn("Senior Python engineer", prompt)
        self.assertNotIn("python\n", prompt.lower())
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        self.assertRegex(report, r"(?i)backends")
        self.assertRegex(report, r"(?i)platforms")
        self.assertRegex(report, r"(?i)count|\d+")
        _assert_no_synthetic_bucket(self, draft, report, bp.load_block_text("reflection", profile))
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_conflict_generate_full_recount_no_general(self):
        """ADR-0008 S1 Conflict: Reflection Generate full recount; multi-area visible; no general."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        bp.save_block_text("reflection", profile, "Prior visible reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)
        llm = _mock_llm("backends: 2\nplatforms: 1\n")
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*backends\b",
            msg="ADR-0008 S1 Conflict: backends section heading matching report",
        )
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*platforms\b",
            msg="ADR-0008 S1 Conflict: platforms section heading matching report",
        )
        tally_only = re.fullmatch(
            r"(?:\s*(?:backends|platforms)\s*[:=-]?\s*\d+\s*)+",
            draft,
            flags=re.I,
        )
        self.assertIsNone(
            tally_only,
            msg="ADR-0008 S1 Conflict: visible text must not be only a line-per-count tally dump",
        )
        _assert_no_synthetic_bucket(self, draft)
        prompt = self._prompt(llm)
        self.assertIn("docker", prompt.lower())
        self.assertIn("REF_OLD_FB", prompt)
        self.assertIn("REF_NEW_FB", prompt)
        self.assertRegex(prompt, r"(?i)platform|backend|applied")
        self.assertNotIn("Senior Python engineer", prompt)
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        self.assertRegex(report, r"(?i)backends")
        self.assertRegex(report, r"(?i)platforms")
        _assert_no_synthetic_bucket(self, draft, report, bp.load_block_text("reflection", profile))
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_empty_update_skips_invalid_want_slice(self):
        """ADR-0008 S1 Empty: Update omits empty Want; remaining slices; no general; bump date."""
        profile = self._profile("da", want=[])
        bp = _bootstrap()
        d = date(2026, 6, 1)
        prior_report = (
            "TECHNICAL ANALYSIS REPORT\n"
            "interest_area backends count=2\n"
            "interest_area platforms count=1\n"
        )
        self._write_prior_report(bp, profile, prior_report)
        bp.save_block_text("reflection", profile, "Prior visible reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)

        llm = _mock_llm("backends: 2\nplatforms: 1\n")
        result = bp.prepare_update("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        prompt = self._prompt(llm)
        self.assertNotIn(
            "WANT SKILLS",
            prompt,
            msg="ADR-0008 S1 Empty: empty Want slice must be omitted from Update",
        )
        self.assertNotIn("docker", prompt.lower())
        self.assertIn("REF_NEW_FB", prompt)
        self.assertNotIn("REF_OLD_FB", prompt)
        self.assertRegex(prompt, r"(?i)backends|platforms")
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*(backends|platforms)\b",
            msg="ADR-0008 S1 Empty: visible headings match remaining-slice report areas",
        )
        _assert_no_synthetic_bucket(self, draft, prompt)
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        _assert_no_synthetic_bucket(self, draft, report)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_empty_generate_skips_invalid_want_slice(self):
        """ADR-0008 S1 Empty: Generate omits empty Want; remaining slices; no general; set date."""
        profile = self._profile("da", want=[])
        bp = _bootstrap()
        d = date(2026, 6, 1)
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)

        llm = _mock_llm("backends: 2\nplatforms: 1\n")
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        prompt = self._prompt(llm)
        self.assertNotIn(
            "WANT SKILLS",
            prompt,
            msg="ADR-0008 S1 Empty: empty Want slice must be omitted from Generate",
        )
        self.assertNotIn("docker", prompt.lower())
        self.assertIn("REF_OLD_FB", prompt)
        self.assertIn("REF_NEW_FB", prompt)
        self.assertRegex(prompt, r"(?i)platform|backend|applied")
        self.assertNotRegex(prompt, r"(?i)preserve|minimal.?edit")
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*(backends|platforms)\b",
            msg="ADR-0008 S1 Empty: visible headings match remaining-slice report areas",
        )
        _assert_no_synthetic_bucket(self, draft, prompt)
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertIsNotNone(bp.last_generated_day("reflection", profile))
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        _assert_no_synthetic_bucket(self, draft, report)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_empty_all_slices_insufficient_skip_no_general(self):
        """ADR-0008 S1 Empty: all Want/feedback/applied empty → insufficient/skip; no general invent."""
        bp = _bootstrap()

        def _run_and_assert_insufficient(
            *,
            mode: str,
            committed: str,
            prior_report: str,
            day: date | None,
        ) -> None:
            profile = self._profile("da", want=[])
            # Empty DB → no feedback, no applied-position analysis.
            if prior_report:
                self._write_prior_report(bp, profile, prior_report)
            if committed:
                bp.save_block_text("reflection", profile, committed)
            if day is not None:
                bp.set_last_generated_day("reflection", profile, day)
            before_text = bp.load_block_text("reflection", profile)
            before_day = bp.last_generated_day("reflection", profile)
            before_report = _load_reflection_report(bp, profile) if prior_report else ""
            llm = _mock_llm("should not invent success")
            outcome_bits: list[str] = []
            draft = ""
            try:
                if mode == "update":
                    result = bp.prepare_update(
                        "reflection", self.db_path, profile, llm
                    )
                else:
                    result = bp.prepare_generate(
                        "reflection", self.db_path, profile, llm
                    )
                draft = str(result.get("draft") or "")
                outcome_bits.append(draft)
                outcome_bits.append(str(result))
            except Exception as exc:  # noqa: BLE001 — either path may surface the outcome
                outcome_bits.append(str(exc))
            joined = "\n".join(outcome_bits)
            # Reported symptom first: empty corpus must not invent counts={"general":1}
            # → visible ## general success prose.
            if re.search(r"(?im)^\s{0,3}#{1,6}\s*general\b", draft):
                self.fail(
                    "ADR-0008 S1 Empty: invented ## general success draft "
                    "must not be presented for accept"
                )
            self.assertNotIn(
                KNOWN_SYNTHETIC_HEADING,
                draft,
                msg=(
                    "ADR-0008 S1 Empty: known synthetic heading ## general "
                    "must not be shown as a success draft"
                ),
            )
            _assert_no_synthetic_bucket(self, draft, joined)
            # No invented success draft presented for accept — clear
            # insufficient/skip instead (not only a narrow ## general shape).
            self.assertFalse(
                bool((draft or "").strip()),
                msg=(
                    "ADR-0008 S1 Empty: must not present an invented success "
                    "Reflection draft for accept"
                ),
            )
            self.assertRegex(
                joined.lower(),
                r"insufficient|skip|not enough|no usable|empty corpus",
                msg=(
                    "ADR-0008 S1 Empty: all-empty corpus must show clear "
                    "insufficient/skip on the Reflection block"
                ),
            )
            self.assertEqual(bp.load_block_text("reflection", profile), before_text)
            self.assertEqual(bp.last_generated_day("reflection", profile), before_day)
            if prior_report:
                self.assertEqual(
                    _load_reflection_report(bp, profile),
                    before_report,
                    msg=(
                        "ADR-0008 S1 Empty: prior report must stay unchanged "
                        "when it was present"
                    ),
                )
            else:
                after_report = ""
                try:
                    after_report = _load_reflection_report(bp, profile)
                except AssertionError:
                    after_report = ""
                self.assertFalse(
                    bool((after_report or "").strip()),
                    msg=(
                        "ADR-0008 S1 Empty: prior report must stay absent "
                        "when it was absent"
                    ),
                )

        # Absent committed / report / date — Generate (hits counts={"general": 1} invent)
        _run_and_assert_insufficient(
            mode="generate",
            committed="",
            prior_report="",
            day=None,
        )
        # Present committed / prior report / date — Update
        _run_and_assert_insufficient(
            mode="update",
            committed="Committed reflection",
            prior_report=(
                "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
            ),
            day=date(2026, 6, 1),
        )

    def test_adr0008_s1_empty_update_gated(self):
        """ADR-0008 S1 Empty: Reflection without last-generated → Update disabled + hint."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = bp.chrome_state("reflection", profile, textarea="")
        self.assertFalse(chrome["update_enabled"])
        self.assertEqual(chrome["update_hint"], UPDATE_HINT)
        self.assertTrue(chrome["generate_enabled"])

    def test_adr0008_s1_empty_save_alone_keeps_date_and_report(self):
        """ADR-0008 S1 Empty: Save alone updates visible file; date D and prior report unchanged."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile, prior_report)
        bp.save_block_text("reflection", profile, "Prior visible")
        bp.set_last_generated_day("reflection", profile, d)
        bp.save_block_text("reflection", profile, "Hand-edited reflection")
        self.assertEqual(
            bp.load_block_text("reflection", profile), "Hand-edited reflection"
        )
        self.assertEqual(bp.last_generated_day("reflection", profile), d)
        self.assertEqual(_load_reflection_report(bp, profile), prior_report)

    def test_adr0008_s1_failure_unusable_result_hard_fail_no_general(self):
        """ADR-0008 S1 Failure: unusable Reflection with usable corpus → hard fail; no general."""
        bp = _bootstrap()
        d = date(2026, 6, 1)

        def _assert_hard_fail(profile: AppConfig, mode: str, llm) -> None:
            before_text = bp.load_block_text("reflection", profile)
            before_day = bp.last_generated_day("reflection", profile)
            before_report = ""
            try:
                before_report = _load_reflection_report(bp, profile)
            except AssertionError:
                before_report = ""
            with self.assertRaises(Exception) as ctx:
                if mode == "update":
                    bp.prepare_update("reflection", self.db_path, profile, llm)
                else:
                    bp.prepare_generate("reflection", self.db_path, profile, llm)
            err = str(ctx.exception)
            self.assertTrue(err, "ADR-0008: hard fail must surface an error on the block")
            self.assertRegex(
                err.lower(),
                r"try again|help fix",
                msg="ADR-0008 S1 Failure: ask try again or get help fixing",
            )
            _assert_no_synthetic_bucket(self, err, before_text)
            self.assertEqual(bp.load_block_text("reflection", profile), before_text)
            self.assertEqual(bp.last_generated_day("reflection", profile), before_day)
            after_report = ""
            try:
                after_report = _load_reflection_report(bp, profile)
            except AssertionError:
                after_report = ""
            self.assertEqual(after_report, before_report)
            _assert_no_synthetic_bucket(self, after_report)
            saved = bp.load_block_text("reflection", profile)
            self.assertNotIn(KNOWN_SYNTHETIC_HEADING, saved)
            self.assertNotRegex(
                saved,
                rf"(?im)^\s{{0,3}}#{{1,6}}\s*{re.escape(KNOWN_SYNTHETIC_BUCKET)}\b",
            )

        # Absent committed / report / date — Generate + model failure
        profile_absent = self._profile("da")
        self._seed_reflection_corpus(d)
        self.assertEqual(bp.load_block_text("reflection", profile_absent), "")
        self.assertIsNone(bp.last_generated_day("reflection", profile_absent))
        llm_boom = MagicMock()
        llm_boom.generate.side_effect = RuntimeError("model exploded")
        _assert_hard_fail(profile_absent, "generate", llm_boom)

        # Present committed / report / date — Update + empty-after-cleanup style unusable
        profile_present = self._profile("da")
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile_present, prior_report)
        bp.save_block_text("reflection", profile_present, "Saved reflection")
        bp.set_last_generated_day("reflection", profile_present, d)
        # Re-seed corpus for this profile's DB (same tmpdir db already seeded).
        llm_empty = _mock_llm("")
        _assert_hard_fail(profile_present, "update", llm_empty)

    def test_adr0008_s1_failure_decline_leaves_visible_date_report(self):
        """ADR-0008 S1 Failure: decline leaves visible Reflection, date, and prior report."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile, prior_report)
        bp.save_block_text("reflection", profile, "Committed reflection")
        bp.set_last_generated_day("reflection", profile, d)
        self._seed_reflection_corpus(d)
        llm = _mock_llm("Would-be reflection")
        bp.prepare_generate("reflection", self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text("reflection", profile), "Committed reflection")
        self.assertEqual(bp.last_generated_day("reflection", profile), d)
        self.assertEqual(_load_reflection_report(bp, profile), prior_report)

    def test_adr0008_s1_failure_concurrent_refused_others_usable(self):
        """ADR-0008 S1 Failure: concurrent Reflection Update/Generate refused; others usable."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.set_last_generated_day("reflection", profile, date(2026, 1, 1))
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 1, 1))
        started = threading.Event()
        release = threading.Event()

        def _slow_generate(prompt, max_tokens=0, **_kwargs):
            started.set()
            release.wait(timeout=5)
            return "Slow reflection"

        llm_slow = MagicMock()
        llm_slow.generate.side_effect = _slow_generate
        errors: list[BaseException] = []

        def _run_first():
            try:
                bp.prepare_update("reflection", self.db_path, profile, llm_slow)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        thread = threading.Thread(target=_run_first)
        thread.start()
        self.assertTrue(started.wait(timeout=5))
        with self.assertRaises(Exception) as ctx:
            bp.prepare_generate(
                "reflection", self.db_path, profile, _mock_llm("Concurrent")
            )
        release.set()
        thread.join(timeout=5)
        self.assertFalse(errors, msg=f"first call should succeed: {errors}")
        self.assertRegex(str(ctx.exception).lower(), r"busy|conflict|in progress|locked")
        other = bp.prepare_generate(SI_BLOCK, self.db_path, profile, _mock_llm("SI ok"))
        self.assertIn("draft", other)


if __name__ == "__main__":
    unittest.main()
