"""ADR-0008 use-case tests: Reflection hard fail vs slice skip; notes-as-visible; context fit.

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

# Distinctive analysis-notes phrase — absent from the hidden technical report / canned render.
DISTINCTIVE_NOTES_PHRASE = "ADR8_NOTES_PHRASE_zebra_lattice_91"
WANT_CTX_MARKER = "want_skill_ctx_fit_marker"
OVERSIZE_FEEDBACK_BALLOON = "REF_OVERSIZE_FB_BALLOON"
OVERSIZE_APPLIED_BALLOON = "REF_OVERSIZE_APPLIED_BALLOON"


def _approx_prompt_tokens(text: str) -> int:
    """Whitespace token count — coarse stand-in for context-window fit in tests."""
    return max(1, len((text or "").split()))


def _notes_after_documented_cleanup(notes: str) -> str:
    """Whitespace / heading normalize — only cleanup ADR-0008 allows before visible draft."""
    text = (notes or "").replace("\r\n", "\n").strip()
    if not text:
        return ""
    lines: list[str] = []
    for line in text.splitlines():
        heading = re.match(r"^(#{1,6})\s+(.*)$", line.strip())
        if heading:
            body = heading.group(2).strip()
            lines.append(f"{heading.group(1)} {body}" if body else heading.group(1))
        else:
            lines.append(line.rstrip())
    cleaned = "\n".join(lines).strip()
    return cleaned + "\n" if cleaned else ""


def _canned_report_substituted_prose(report: str) -> str:
    """Canned paragraphs built from report counts — must not be the visible draft."""
    counts: dict[str, int] = {}
    for match in re.finditer(
        r"(?i)interest_area\s+(\S+)\s+count\s*=\s*(\d+)",
        report or "",
    ):
        counts[match.group(1).strip().lower()] = int(match.group(2))
    if not counts:
        return ""
    parts: list[str] = []
    for area, count in counts.items():
        parts.append(f"## {area}")
        parts.append(
            f"Interest in {area} shows up across recent applications and feedback "
            f"({count} signal{'s' if count != 1 else ''}). "
            f"I am reflecting on how {area} fits my growth path."
        )
    return "\n\n".join(parts) + "\n"


def _multi_area_notes() -> str:
    return (
        f"## backends\n"
        f"{DISTINCTIVE_NOTES_PHRASE} — backends remain a core interest.\n\n"
        f"## platforms\n"
        f"Platforms growth continues alongside backends.\n"
    )


def _single_area_notes() -> str:
    return (
        f"## platforms\n"
        f"{DISTINCTIVE_NOTES_PHRASE} — platforms path from remaining slices.\n"
    )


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
        testcase.assertNotRegex(
            blob,
            rf"(?i)interest_area\s+{re.escape(KNOWN_SYNTHETIC_BUCKET)}\b",
            msg="ADR-0008: known synthetic interest bucket general must not appear",
        )


def _assert_visible_is_notes_not_canned(
    testcase: unittest.TestCase,
    *,
    draft: str,
    notes: str,
    report: str,
    label: str,
) -> None:
    """Lock notes-as-visible Then: cleanup(notes), distinctive phrase, ≠ canned, not tally-only."""
    expected = _notes_after_documented_cleanup(notes)
    testcase.assertIn(
        DISTINCTIVE_NOTES_PHRASE,
        draft,
        msg=(
            f"{label}: visible draft must contain distinctive analysis-notes "
            f"phrase absent from the hidden report (notes-as-visible)"
        ),
    )
    testcase.assertNotIn(
        DISTINCTIVE_NOTES_PHRASE,
        report or "",
        msg=f"{label}: fixture phrase must be absent from the hidden report",
    )
    canned = _canned_report_substituted_prose(report)
    testcase.assertNotIn(
        DISTINCTIVE_NOTES_PHRASE,
        canned,
        msg=f"{label}: canned report render must not include the distinctive notes phrase",
    )
    testcase.assertEqual(
        draft,
        expected,
        msg=(
            f"{label}: visible Reflection must equal analysis notes after only "
            f"documented cleanup (whitespace / heading normalize)"
        ),
    )
    testcase.assertNotEqual(
        draft,
        canned,
        msg=(
            f"{label}: draft must not equal canned report-substituted prose"
        ),
    )
    tally_only = re.fullmatch(
        r"(?:\s*(?:\w+)\s*[:=-]?\s*\d+\s*)+",
        draft,
        flags=re.I,
    )
    testcase.assertIsNone(
        tally_only,
        msg=f"{label}: draft must not be only a line-per-count listing of report tallies",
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

    def _profile(
        self,
        *langs: str,
        want: list[str] | None = None,
        n_ctx: int | None = None,
        portrait_max_tokens: int | None = None,
    ) -> AppConfig:
        profile = _profile_with_langs(
            *langs, portrait_path=self.portrait_path, want=want
        )
        profile.default_cv_path = self.cv_path
        if n_ctx is not None:
            profile.n_ctx = int(n_ctx)
        if portrait_max_tokens is not None:
            profile.portrait_max_tokens = int(portrait_max_tokens)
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

    def _seed_oversize_feedback_and_applied(self, d: date, *, balloon_words: int = 400) -> None:
        fb_balloon = " ".join(
            f"{OVERSIZE_FEEDBACK_BALLOON}_{i}" for i in range(balloon_words)
        )
        ap_balloon = " ".join(
            f"{OVERSIZE_APPLIED_BALLOON}_{i}" for i in range(balloon_words)
        )
        fb = _insert_applied(self.db_path, "https://example.com/ref-fb-balloon", company="FbBig")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(
            self.db_path, fb, f"REF_NEW_FB interest: platforms {fb_balloon}"
        )
        _set_job_updated_at(
            self.db_path,
            fb,
            datetime(d.year, d.month, d.day, 12, 0, tzinfo=timezone.utc),
        )
        ap = _insert_applied(self.db_path, "https://example.com/ref-ap-balloon", company="ApBig")
        _set_job_updated_at(
            self.db_path,
            ap,
            datetime(d.year, d.month, d.day, 14, 0, tzinfo=timezone.utc),
        )
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute(
                "UPDATE jobs SET title=?, description=? WHERE id=?",
                (
                    "Platform Engineer",
                    f"Applied position analysis seed interest: backends {ap_balloon}",
                    int(ap),
                ),
            )
            conn.commit()
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# S1 — Reflection Update vs Generate: hard fail vs slice skip; no invented bucket
# ---------------------------------------------------------------------------


class Adr0008S1ReflectionHardFailVsSliceSkipTest(_Adr0008Case):
    def test_adr0008_s1_success_update_prior_report_delta_notes_as_visible(self):
        """ADR-0008 S1 Success: Update prior+delta; visible draft = notes; no general."""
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

        notes = _multi_area_notes()
        llm = _mock_llm(notes)
        result = bp.prepare_update("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        self.assertIn("diff-line", result["diff_html"])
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
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        self.assertRegex(report, r"(?i)backends")
        self.assertRegex(report, r"(?i)platforms")
        self.assertRegex(report, r"(?i)count|\d+")
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*backends\b",
            msg="ADR-0008 S1 Success: more than one interest-area section (backends)",
        )
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*platforms\b",
            msg="ADR-0008 S1 Success: more than one interest-area section (platforms)",
        )
        _assert_visible_is_notes_not_canned(
            self, draft=draft, notes=notes, report=report, label="ADR-0008 S1 Success"
        )
        _assert_no_synthetic_bucket(self, draft, report, bp.load_block_text("reflection", profile))
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_conflict_generate_full_recount_notes_as_visible(self):
        """ADR-0008 S1 Conflict: Generate full recount; visible draft = notes; no general."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        bp.save_block_text("reflection", profile, "Prior visible reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)
        notes = _multi_area_notes()
        llm = _mock_llm(notes)
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        draft = result["draft"]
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
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*backends\b",
            msg="ADR-0008 S1 Conflict: more than one interest-area section (backends)",
        )
        self.assertRegex(
            draft,
            r"(?im)^\s{0,3}#{1,6}\s*platforms\b",
            msg="ADR-0008 S1 Conflict: more than one interest-area section (platforms)",
        )
        _assert_visible_is_notes_not_canned(
            self, draft=draft, notes=notes, report=report, label="ADR-0008 S1 Conflict"
        )
        _assert_no_synthetic_bucket(self, draft, report, bp.load_block_text("reflection", profile))
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_empty_update_skips_invalid_want_slice_notes_as_visible(self):
        """ADR-0008 S1 Empty: Update omits empty Want; notes draft; no general; bump date."""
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

        notes = _single_area_notes()
        llm = _mock_llm(notes)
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
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        _assert_visible_is_notes_not_canned(
            self,
            draft=draft,
            notes=notes,
            report=report,
            label="ADR-0008 S1 Empty (Update skip Want)",
        )
        _assert_no_synthetic_bucket(self, draft, report, prompt)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s1_empty_generate_skips_invalid_want_slice_notes_as_visible(self):
        """ADR-0008 S1 Empty: Generate omits empty Want; notes draft; no general; set date."""
        profile = self._profile("da", want=[])
        bp = _bootstrap()
        d = date(2026, 6, 1)
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_reflection_corpus(d)

        notes = _single_area_notes()
        llm = _mock_llm(notes)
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
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertIsNotNone(bp.last_generated_day("reflection", profile))
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        _assert_visible_is_notes_not_canned(
            self,
            draft=draft,
            notes=notes,
            report=report,
            label="ADR-0008 S1 Empty (Generate skip Want)",
        )
        _assert_no_synthetic_bucket(self, draft, report, prompt)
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

        _run_and_assert_insufficient(
            mode="generate",
            committed="",
            prior_report="",
            day=None,
        )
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
        """ADR-0008 S1 Failure: unusable Reflection (not empty-notes / not leftover-fit) → hard fail."""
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
        # (empty notes after cleanup → S2 Failure; leftover-won't-fit → S3 Failure)
        profile_absent = self._profile("da")
        self._seed_reflection_corpus(d)
        self.assertEqual(bp.load_block_text("reflection", profile_absent), "")
        self.assertIsNone(bp.last_generated_day("reflection", profile_absent))
        llm_boom = MagicMock()
        llm_boom.generate.side_effect = RuntimeError("model exploded")
        _assert_hard_fail(profile_absent, "generate", llm_boom)

        # Present committed / report / date — Update + model failure
        profile_present = self._profile("da")
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile_present, prior_report)
        bp.save_block_text("reflection", profile_present, "Saved reflection")
        bp.set_last_generated_day("reflection", profile_present, d)
        llm_boom2 = MagicMock()
        llm_boom2.generate.side_effect = RuntimeError("model exploded")
        _assert_hard_fail(profile_present, "update", llm_boom2)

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
        notes = _multi_area_notes()
        llm = _mock_llm(notes)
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


# ---------------------------------------------------------------------------
# S2 — Reflection visible draft is model analysis notes
# ---------------------------------------------------------------------------


class Adr0008S2ReflectionNotesAsVisibleTest(_Adr0008Case):
    def test_adr0008_s2_success_visible_draft_equals_notes_not_canned(self):
        """ADR-0008 S2 Success: visible draft = notes after cleanup; ≠ canned; not tally-only."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 6, 1)
        self._seed_reflection_corpus(d)
        notes = (
            f"  ##   backends  \n"
            f"{DISTINCTIVE_NOTES_PHRASE} — backends remain a core interest.\n\n"
            f"## platforms\n"
            f"Platforms growth continues alongside backends.\n"
        )
        llm = _mock_llm(notes)
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        # Report may be pending until accept — use pending or post-accept.
        bp.accept_block("reflection", profile, draft)
        report = _load_reflection_report(bp, profile)
        self.assertTrue(
            (report or "").strip(),
            msg="ADR-0008 S2 Success: hidden technical report with counts must exist",
        )
        self.assertNotIn(DISTINCTIVE_NOTES_PHRASE, report)
        _assert_visible_is_notes_not_canned(
            self, draft=draft, notes=notes, report=report, label="ADR-0008 S2 Success"
        )

    def test_adr0008_s2_failure_empty_notes_hard_fail_no_canned(self):
        """ADR-0008 S2 Failure: empty notes after cleanup → unchanged; error; no canned; no general."""
        bp = _bootstrap()
        d = date(2026, 6, 1)

        def _assert_empty_notes_fail(profile: AppConfig, mode: str) -> None:
            before_text = bp.load_block_text("reflection", profile)
            before_day = bp.last_generated_day("reflection", profile)
            before_report = ""
            try:
                before_report = _load_reflection_report(bp, profile)
            except AssertionError:
                before_report = ""
            llm = _mock_llm("   \n\t  \n")
            draft = ""
            err = ""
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
            except Exception as exc:  # noqa: BLE001
                err = str(exc)
            self.assertTrue(
                err,
                msg="ADR-0008 S2 Failure: empty notes must surface an error on the block",
            )
            canned = _canned_report_substituted_prose(
                before_report
                or "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
            )
            self.assertFalse(
                bool((draft or "").strip()),
                msg=(
                    "ADR-0008 S2 Failure: no canned report-substituted prose "
                    "as a successful draft"
                ),
            )
            if draft.strip():
                self.assertNotEqual(
                    draft,
                    canned,
                    msg="ADR-0008 S2 Failure: must not present canned prose as success draft",
                )
            _assert_no_synthetic_bucket(self, draft, err)
            self.assertEqual(bp.load_block_text("reflection", profile), before_text)
            self.assertEqual(bp.last_generated_day("reflection", profile), before_day)
            after_report = ""
            try:
                after_report = _load_reflection_report(bp, profile)
            except AssertionError:
                after_report = ""
            self.assertEqual(after_report, before_report)
            self.assertNotIn(KNOWN_SYNTHETIC_HEADING, draft)
            self.assertNotIn(KNOWN_SYNTHETIC_HEADING, bp.load_block_text("reflection", profile))

        profile_absent = self._profile("da")
        self._seed_reflection_corpus(d)
        self.assertEqual(bp.load_block_text("reflection", profile_absent), "")
        self.assertIsNone(bp.last_generated_day("reflection", profile_absent))
        _assert_empty_notes_fail(profile_absent, "generate")

        profile_present = self._profile("da")
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile_present, prior_report)
        bp.save_block_text("reflection", profile_present, "Saved reflection")
        bp.set_last_generated_day("reflection", profile_present, d)
        _assert_empty_notes_fail(profile_present, "update")


# ---------------------------------------------------------------------------
# S3 — Reflection Update vs Generate: oversized corpus vs model context
# ---------------------------------------------------------------------------


class Adr0008S3ReflectionContextFitTest(_Adr0008Case):
    def test_adr0008_s3_success_trim_lower_priority_keep_want_notes_draft(self):
        """ADR-0008 S3 Success: trim/drop applied+feedback before Want; Want remains; notes draft."""
        bp = _bootstrap()
        d = date(2026, 6, 1)
        profile = self._profile(
            "da",
            want=[WANT_CTX_MARKER, "docker"],
            n_ctx=768,
            portrait_max_tokens=256,
        )
        n_ctx_before = int(profile.n_ctx)
        bp.save_block_text("reflection", profile, "Prior visible reflection")
        bp.set_last_generated_day("reflection", profile, d)
        _write(self.portrait_path, "SI stays")
        bp.save_block_text("voice:da", profile, "Voice stays")
        self._seed_oversize_feedback_and_applied(d, balloon_words=400)

        notes = _multi_area_notes()
        llm = _mock_llm(notes)
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        draft = result["draft"]
        prompt = self._prompt(llm)
        budget = max(256, int(profile.portrait_max_tokens))
        # Then: applied/feedback hard-bound/trim/drop before Want is reduced.
        # Fail if those balloons still dominate the write — do not cue on bare
        # "feedback"/"applied"/"trim" words that an untrimmed corpus already has.
        seeded_balloon_words = 400
        untrimmed_approx = (
            _approx_prompt_tokens(WANT_CTX_MARKER)
            + _approx_prompt_tokens("docker")
            + seeded_balloon_words
            + seeded_balloon_words
        )
        self.assertGreater(
            untrimmed_approx + budget,
            int(profile.n_ctx),
            msg=(
                "ADR-0008 S3 Success: fixture must leave full prepared input "
                "oversize before trim/drop (Want alone still fits)"
            ),
        )
        self.assertIn(
            WANT_CTX_MARKER,
            prompt.lower(),
            msg=(
                "ADR-0008 S3 Success: Want remains in the write input when "
                "Want alone would fit"
            ),
        )
        balloon_fb = prompt.count(OVERSIZE_FEEDBACK_BALLOON)
        balloon_ap = prompt.count(OVERSIZE_APPLIED_BALLOON)
        self.assertLessEqual(
            balloon_fb + balloon_ap,
            seeded_balloon_words // 5,
            msg=(
                "ADR-0008 S3 Success: applied-position analysis and feedback "
                "must be hard-bounded, trimmed, or dropped before Want is "
                "reduced or omitted — oversize feedback/applied balloon markers "
                "must be absent or sharply reduced in the fitted write input "
                f"(fb={balloon_fb}, applied={balloon_ap}, "
                f"seeded={seeded_balloon_words} each)"
            ),
        )
        used = _approx_prompt_tokens(prompt) + budget
        self.assertLessEqual(
            used,
            int(profile.n_ctx),
            msg=(
                "ADR-0008 S3 Success: write input after trim/drop must fit n_ctx "
                f"with room for completion (used≈{used}, n_ctx={profile.n_ctx})"
            ),
        )
        self.assertIn("diff-line", result["diff_html"])
        bp.accept_block("reflection", profile, draft)
        self.assertEqual(bp.load_block_text("reflection", profile), draft)
        self.assertGreater(bp.last_generated_day("reflection", profile), d)
        report = _load_reflection_report(bp, profile)
        _assert_visible_is_notes_not_canned(
            self, draft=draft, notes=notes, report=report, label="ADR-0008 S3 Success"
        )
        _assert_no_synthetic_bucket(self, draft, report)
        self.assertEqual(int(profile.n_ctx), n_ctx_before)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "SI stays")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice stays")

    def test_adr0008_s3_failure_leftover_oversize_raise_n_ctx_no_invent(self):
        """ADR-0008 S3 Failure: leftover still oversize → unchanged; raise n_ctx; no invent; no auto-write."""
        bp = _bootstrap()
        d = date(2026, 6, 1)
        # Want alone already overflows a tiny context even after lower-priority drop.
        huge_want = [
            f"want_bulk_skill_{i}_" + ("x" * 48) for i in range(400)
        ]
        profile = self._profile(
            "da",
            want=huge_want,
            n_ctx=512,
            portrait_max_tokens=256,
        )
        n_ctx_before = int(profile.n_ctx)
        prior_report = "TECHNICAL ANALYSIS REPORT\ninterest_area backends count=2\n"
        self._write_prior_report(bp, profile, prior_report)
        bp.save_block_text("reflection", profile, "Saved reflection before refuse")
        bp.set_last_generated_day("reflection", profile, d)
        self._seed_oversize_feedback_and_applied(d, balloon_words=200)

        before_text = bp.load_block_text("reflection", profile)
        before_day = bp.last_generated_day("reflection", profile)
        before_report = _load_reflection_report(bp, profile)
        llm = _mock_llm(_multi_area_notes())
        draft = ""
        err = ""
        try:
            result = bp.prepare_generate("reflection", self.db_path, profile, llm)
            draft = str(result.get("draft") or "")
        except Exception as exc:  # noqa: BLE001
            err = str(exc)
        # Then: suggestion to raise/increase/enlarge n_ctx (verb near n_ctx).
        # Must not pass on bare "n_ctx" + "profile settings" without that verb.
        self.assertRegex(
            (err or "").lower(),
            r"(?:raise|increase|enlarge)\s+.{0,48}\bn_ctx\b|"
            r"\bn_ctx\b.{0,48}(?:raise|increase|enlarge)",
            msg=(
                "ADR-0008 S3 Failure: block error must suggest raising/increasing "
                "n_ctx (raise|increase|enlarge or equivalent near n_ctx; "
                "n_ctx + profile settings alone is not enough; "
                "empty/missing refuse error also fails this Then)"
            ),
        )
        self.assertEqual(bp.load_block_text("reflection", profile), before_text)
        self.assertEqual(bp.last_generated_day("reflection", profile), before_day)
        self.assertEqual(_load_reflection_report(bp, profile), before_report)
        self.assertEqual(int(profile.n_ctx), n_ctx_before)
        self.assertFalse(
            bool((draft or "").strip()),
            msg="ADR-0008 S3 Failure: no invented filler Reflection draft for accept",
        )
        _assert_no_synthetic_bucket(self, draft, err, before_text)
        self.assertNotIn(KNOWN_SYNTHETIC_HEADING, draft)
        self.assertNotIn(KNOWN_SYNTHETIC_HEADING, bp.load_block_text("reflection", profile))


if __name__ == "__main__":
    unittest.main()
