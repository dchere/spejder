"""ADR-0006 use-case tests: Self-introduction and Reflection corpora, prep, report.

Integration / scenario tests only. Production seams expected via
`spejder.workflows.bootstrap_blocks` and the Portrait-page card stack.
Missing seams fail as AssertionError (not collection errors).

Supersedes ADR-0003 S1, S3, S4 scenario tests (removed from
`test_adr0003_bootstrap_portrait_voice.py`).

ADR-0006 S1 is superseded by ADR-0009 S1 — those scenario tests live in
`test_adr0009_portrait_bootstrap_chrome.py` (S1 class removed here).

ADR-0006 S2 is superseded by ADR-0007 S1 — those scenario tests live in
`test_adr0007_self_introduction_no_filler.py` (S2 class removed here).

ADR-0006 S5 is superseded by ADR-0008 S1 — those scenario tests live in
`test_adr0008_reflection_no_invented_bucket.py` (S5 class removed here).
"""

from __future__ import annotations

import importlib
import os
import re
import sqlite3
import tempfile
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

SI_BLOCK = "portrait"  # committed Self-introduction block id (file beside portrait path)
PERSON_TRUTH_P = "PERSON_TRUTH_P"
CONFLICT_CLAIM_Q = "CONFLICT_CLAIM_Q"
EMPLOYER_E = "EmployerEvilE"
ROLE_STRING_R = "ROLE_STRING_R"
CONTACT_C = "contact-c@example-c.test"
RAW_LETTER_ONLY = "RAW_LETTER_BODY_ONLY_MARKER"
ACCENT_ON_OR_AFTER = "ACCENT_ON_OR_AFTER_MARKER"
ACCENT_BEFORE = "ACCENT_BEFORE_D_MARKER"
TARGET_ROLE = "Staff Widgeteer TargetRole"


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0006: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _require(bp, name: str):
    obj = getattr(bp, name, None)
    if obj is None:
        raise AssertionError(f"ADR-0006: bootstrap_blocks.{name} is required")
    return obj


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
    detector = MagicMock()
    detector.predict.return_value = ([f"__label__{lang}"], [confidence])
    return patch(
        "spejder.managers.language_manager.detection._get_language_checker_detector",
        return_value=detector,
    )


def _load_reflection_report(bp, profile: AppConfig) -> str:
    """Technical analysis report text artifact (not DB, not Copy)."""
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
    # Sibling text artifact beside other generated artifacts / portrait file.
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
        "ADR-0006: Reflection technical analysis report artifact seam missing "
        "(load_reflection_report / reflection_report_path / sibling .txt)"
    )


def _db_contains_text(db_path: str, needle: str) -> bool:
    conn = sqlite3.connect(db_path)
    try:
        cur = conn.cursor()
        cur.execute("SELECT name FROM sqlite_master WHERE type='table'")
        tables = [row[0] for row in cur.fetchall()]
        for table in tables:
            cur.execute(f"SELECT * FROM {table} LIMIT 500")
            for row in cur.fetchall():
                if any(needle in str(cell) for cell in row if cell is not None):
                    return True
    finally:
        conn.close()
    return False


class _Adr0006Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.report_dir = os.path.join(self.tmpdir, "outbox")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        os.makedirs(self.report_dir, exist_ok=True)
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
        self.assertTrue(llm.generate.called, "ADR-0006: expected an LLM call")
        args, kwargs = llm.generate.call_args
        if args:
            return str(args[0])
        return str(kwargs.get("prompt", ""))

    def _seed_si_corpus_with_accents_and_excluded(
        self, profile: AppConfig, d: date
    ) -> None:
        """CV/Have already on profile; add Want, feedback, raw letters, day-split accents."""
        bp = _bootstrap()
        # Distinct companies so upsert_job does not collapse rows; employer E stays in letter text.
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
        del bp


# ---------------------------------------------------------------------------
# S1 — Flat card stack: Self-introduction label and shared chrome
# (superseded by ADR-0009 S1 — tests removed; see test_adr0009_portrait_bootstrap_chrome.py)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# S2 — Self-introduction Update vs Generate
# (superseded by ADR-0007 S1 — tests removed; see test_adr0007_self_introduction_no_filler.py)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# S3 — Self-introduction credibility and letter-accent prep
# ---------------------------------------------------------------------------


STOCK_PHRASE = "I am passionate about building reliable software systems."
UNIQUE_A = "I uniquely led the north-star platform UNIQUE_A_MARKER"
UNIQUE_B = "I uniquely mentored twelve engineers UNIQUE_B_MARKER"
DA_UNIQUE_RAW = "Jeg leder Kubernetes-migrationer UNIQUE_DA_MARKER"
DA_UNIQUE_EN = "I lead Kubernetes migrations UNIQUE_EN_FROM_DA"
OPENING_LINE = "I open every letter the same way OPENING_LINE_MARKER."
# Role token that naive mid-word scrub would punch out of "leadership".
PREP_ROLE = "Lead"
PREP_CONTACT = "prep-contact@example-prep.test"
PREP_EMPLOYER = "PrepEmployerCo"

# S3 Conflict (keep-original): distinct letters kept into merge as English path.
KEEP_EN_MARKER = "KEEP_ORIGINAL_EN_MARKER"
KEEP_UK_MARKER = "KEEP_ORIGINAL_UK_MARKER"
KEEP_LOWCONF_MARKER = "KEEP_ORIGINAL_LOWCONF_MARKER"
KEEP_EN_LETTER = (
    f"I delivered multi-region failover {KEEP_EN_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
KEEP_UK_LETTER = (
    f"Я побудував розподілені системи {KEEP_UK_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
KEEP_LOWCONF_LETTER = (
    f"Jeg arbejdede med observability {KEEP_LOWCONF_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
# Other letter that still translates (row: "other letters may still translate").
KEEP_SIBLING_DA_RAW = "Jeg automatiserede release-tog KEEP_SIBLING_DA_MARKER"
KEEP_SIBLING_DA_EN = "I automated the release train KEEP_SIBLING_EN_MARKER"

# S3 Conflict (mixed-within-letter): one letter mixes configured-source + English lines.
MIXED_DA_LINE = "Jeg bygger skalérbare APIer MIXED_DA_MARKER"
MIXED_DA_EN = "I build scalable APIs MIXED_EN_FROM_DA"
MIXED_EN_LINE = (
    "I also shipped the billing cutover MIXED_EN_LINE_MARKER with care."
)
MIXED_WITHIN_LETTER = (
    f"{MIXED_DA_LINE}\n"
    f"{MIXED_EN_LINE}\n"
    f"Email {PREP_CONTACT}."
)


def _patch_content_aware_detector(default_lang: str = "en", default_conf: float = 0.95):
    """FastText-like: DA/UK markers and low-conf / mixed whole-letter cues."""

    def _predict(sample, k=1):
        del k
        text = str(sample or "").replace("\n", " ")
        if KEEP_LOWCONF_MARKER in text:
            return (["__label__da"], [0.3])
        if KEEP_UK_MARKER in text or "Я " in text:
            return (["__label__uk"], [0.95])
        if KEEP_EN_MARKER in text and "Jeg " not in text and "MIXED_DA" not in text:
            return (["__label__en"], [0.95])
        # Whole mixed letter (both markers) → configured source at threshold.
        if "MIXED_DA_MARKER" in text and "MIXED_EN_LINE_MARKER" in text:
            return (["__label__da"], [0.95])
        if "MIXED_DA_MARKER" in text or "Jeg " in text or "UNIQUE_DA_MARKER" in text:
            return (["__label__da"], [0.95])
        if "MIXED_EN_LINE_MARKER" in text:
            return (["__label__en"], [0.95])
        return ([f"__label__{default_lang}"], [default_conf])

    detector = MagicMock()
    detector.predict.side_effect = _predict
    return patch(
        "spejder.managers.language_manager.detection._get_language_checker_detector",
        return_value=detector,
    )


def _start_translate_patches(fake_translate):
    """Patch translate at language_manager and prepare import site if present."""
    import spejder.workflows.bootstrap_blocks_prepare as prep_mod

    patchers = [
        patch(
            "spejder.managers.language_manager.text_translation.translate_text_to_english_if_needed",
            side_effect=fake_translate,
        ),
    ]
    if hasattr(prep_mod, "translate_text_to_english_if_needed"):
        patchers.append(
            patch.object(
                prep_mod,
                "translate_text_to_english_if_needed",
                side_effect=fake_translate,
            )
        )
    for p in patchers:
        p.start()
    return patchers


class Adr0006S3CredibilityAndPrepTest(_Adr0006Case):
    def test_adr0006_s3_success_prefer_p_strip_q_e_c_r_on_copy(self):
        """ADR-0006 S3 Success: draft/Copy have P not Q/E/C; Copy omits role R."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Prior SI")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        self._seed_si_corpus_with_accents_and_excluded(profile, d)

        def _generate(prompt, max_tokens=0, **_kwargs):
            # Model echoes corpus signals; credibility/prep must prefer P and strip E/C/Q/R.
            parts = []
            if PERSON_TRUTH_P in prompt:
                parts.append(f"I am {PERSON_TRUTH_P}.")
            if CONFLICT_CLAIM_Q in prompt and "prefer" not in prompt.lower() and "outrank" not in prompt.lower() and "credibility" not in prompt.lower():
                parts.append(f"Also {CONFLICT_CLAIM_Q}.")
            for token in (EMPLOYER_E, CONTACT_C, ROLE_STRING_R, CONFLICT_CLAIM_Q):
                if token in prompt and token not in "".join(parts):
                    # If prep leaked forbidden tokens into the model input without
                    # credibility guards, surface them so the Then fails.
                    if token == CONFLICT_CLAIM_Q and PERSON_TRUTH_P in prompt:
                        continue
                    parts.append(token)
            return " ".join(parts) or "I work broadly."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        # Prep must feed processed letter accents (person themes) while stripping
        # contacts/employer from the prep feed — not omit accents entirely.
        self.assertIn(ACCENT_ON_OR_AFTER, prompt)
        self.assertIn(PERSON_TRUTH_P, prompt)
        self.assertRegex(prompt, r"(?i)credib|prefer|outrank|CV|Have")
        self.assertNotIn(CONTACT_C, prompt)
        self.assertNotIn(EMPLOYER_E, prompt)
        self.assertNotIn(RAW_LETTER_ONLY, prompt)
        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        chrome = bp.chrome_state(SI_BLOCK, profile, textarea=draft)
        copy_text = chrome["copy_text"]
        self.assertIn(PERSON_TRUTH_P, draft)
        self.assertIn(PERSON_TRUTH_P, copy_text)
        for bad in (CONFLICT_CLAIM_Q, EMPLOYER_E, CONTACT_C):
            self.assertNotIn(bad, draft)
            self.assertNotIn(bad, copy_text)
        self.assertNotIn(ROLE_STRING_R, copy_text)

    def test_adr0006_s3_success_translate_merge_scrub_meta_cover_feed(self):
        """ADR-0006 S3 Success: whole-letter translate → merge meta-cover → scrub; EN free prose."""
        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)

        # Distinct job companies so upsert_job does not collapse rows; employer scrub
        # still targets PREP_EMPLOYER in the letter body.
        da_job = _insert_applied(
            self.db_path, "https://example.com/s3-prep-da", company="PrepDaCo"
        )
        en_a = _insert_applied(
            self.db_path, "https://example.com/s3-prep-en-a", company="PrepEnACo"
        )
        en_b = _insert_applied(
            self.db_path, "https://example.com/s3-prep-en-b", company="PrepEnBCo"
        )
        da_letter = (
            f"{OPENING_LINE}\n{STOCK_PHRASE}\n{DA_UNIQUE_RAW}\n"
            f"Dear Hiring Manager at {PREP_EMPLOYER},\n"
            f"Email {PREP_CONTACT}.\n"
            f"I am applying for {PREP_ROLE}. My leadership is strong."
        )
        # Mixed languages; shared stock phrase; unique constructions; role/contact/employer;
        # "leadership" must survive scrub of role token "Lead" without mid-word holes.
        _force_cover_letter(self.db_path, da_job, da_letter, when)
        _force_cover_letter(
            self.db_path,
            en_a,
            (
                f"{OPENING_LINE}\n{STOCK_PHRASE}\n{UNIQUE_A}\n"
                f"Dear Hiring Manager at {PREP_EMPLOYER},\n"
                f"Email {PREP_CONTACT}.\n"
                f"I am applying for {PREP_ROLE}. My leadership is strong."
            ),
            when,
        )
        _force_cover_letter(
            self.db_path,
            en_b,
            (
                f"{OPENING_LINE}\n{STOCK_PHRASE}\n{UNIQUE_B}\n"
                f"Dear Hiring Manager at {PREP_EMPLOYER},\n"
                f"Email {PREP_CONTACT}.\n"
                f"I am applying for {PREP_ROLE}. My leadership is strong."
            ),
            when,
        )

        translate_calls: list[str] = []

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del runtime_profile, translation_cache
            body = text or ""
            translate_calls.append(body)
            if "UNIQUE_DA_MARKER" in body:
                return (
                    body.replace(DA_UNIQUE_RAW, DA_UNIQUE_EN).replace(
                        "Jeg leder Kubernetes-migrationer",
                        "I lead Kubernetes migrations",
                    )
                )
            return body

        def _generate(prompt, max_tokens=0, **_kwargs):
            del max_tokens, _kwargs
            # Unconstrained model may dump delimiter-joined repeats; product must not
            # accept that shape as the Self-introduction draft.
            if "PROCESSED LETTER ACCENTS:" in prompt:
                accent = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]
                return (
                    f"{OPENING_LINE}\n{OPENING_LINE}\n{OPENING_LINE}\n"
                    f"{accent}"
                )
            return "I collaborate widely across teams."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        # Content-aware LID: whole DA letter → da; English letters stay English.
        detector_p = _patch_content_aware_detector()
        detector_p.start()
        patchers = _start_translate_patches(_fake_translate)
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        finally:
            for p in reversed(patchers):
                p.stop()
            detector_p.stop()

        prompt = self._prompt(llm)
        self.assertIn(
            "PROCESSED LETTER ACCENTS:",
            prompt,
            msg="ADR-0006 S3 Success: usable accent feed must reach the write prompt",
        )
        accent_feed = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]

        # Whole-letter translate first (configured source → English; English stays).
        self.assertTrue(
            any(
                "UNIQUE_DA_MARKER" in call
                and OPENING_LINE in call
                and STOCK_PHRASE in call
                for call in translate_calls
            ),
            msg=(
                "ADR-0006 S3 Success: Prep translates each whole configured-source-language "
                "letter into English first (one language decision / translate unit per letter, "
                "not per line)"
            ),
        )
        self.assertTrue(
            any(
                UNIQUE_A in call and "UNIQUE_DA_MARKER" not in call
                for call in translate_calls
            )
            or UNIQUE_A in accent_feed,
            msg="ADR-0006 S3 Success: English letters stay English into the merge",
        )
        self.assertIn(
            "UNIQUE_EN_FROM_DA",
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: configured-source-language letter must be "
                "translated into English before merge"
            ),
        )
        self.assertNotIn(
            "UNIQUE_DA_MARKER",
            accent_feed,
            msg="ADR-0006 S3 Success: raw non-English letter body must not remain after translate",
        )

        # Merge one-by-one into a meta-cover: dedupe stock; keep unique constructions.
        self.assertLessEqual(
            accent_feed.count(STOCK_PHRASE),
            1,
            msg=(
                "ADR-0006 S3 Success: merge must remove common phrase accumulation "
                f"(stock phrase count={accent_feed.count(STOCK_PHRASE)})"
            ),
        )
        self.assertIn(UNIQUE_A, accent_feed)
        self.assertIn(UNIQUE_B, accent_feed)
        self.assertIn("UNIQUE_EN_FROM_DA", accent_feed)

        # Not a delimiter dump of near-identical fragments.
        self.assertNotRegex(
            accent_feed,
            r"(?s)\S.+\n\n---\n\n\S",
            msg=(
                "ADR-0006 S3 Success: accent feed must be one merged meta-cover, "
                "not a delimiter-joined stack of letter fragments"
            ),
        )
        self.assertLessEqual(
            accent_feed.count(OPENING_LINE),
            1,
            msg="ADR-0006 S3 Success: merge must not keep repeated identical opening lines",
        )

        # Scrub contacts/employer/role without mid-word holes in unrelated words.
        self.assertNotIn(PREP_CONTACT, accent_feed)
        self.assertNotIn(PREP_EMPLOYER, accent_feed)
        self.assertNotIn(
            PREP_ROLE,
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: scrub must remove role token from "
                "meta-cover accent feed"
            ),
        )
        self.assertIn(
            "leadership",
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: scrub of role token must not punch mid-word "
                "holes in unrelated words (leadership)"
            ),
        )
        self.assertNotIn(
            " ership",
            accent_feed.lower(),
            msg="ADR-0006 S3 Success: scrub must not leave mid-word hole ' ership'",
        )
        without_leadership = re.sub(
            r"leadership", "", accent_feed, flags=re.IGNORECASE
        ).lower()
        self.assertNotIn(
            "ership",
            without_leadership,
            msg="ADR-0006 S3 Success: scrub must not leave orphan 'ership' from leadership",
        )

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        self.assertRegex(text, r"(?i)\bI\b", msg="ADR-0006 S3 Success: accepted draft first-person")
        # Stronger than bare [A-Za-z]{3,}: English free-prose shape (first person + structure).
        self.assertRegex(
            text,
            r"(?is)\bI\b.+\b(the|and|to|of|my|with|across|teams?|leadership|platform|engineers?)\b",
            msg=(
                "ADR-0006 S3 Success: accepted draft English first-person free prose "
                "(not delimiter dump / endless opening repeat)"
            ),
        )
        self.assertNotIn(
            "UNIQUE_DA_MARKER",
            text,
            msg="ADR-0006 S3 Success: accepted draft must not retain configured-source markers",
        )
        self.assertNotRegex(
            text,
            r"(?s)\S.+\n\n---\n\n\S",
            msg="ADR-0006 S3 Success: accepted draft must not be a delimiter-joined accent dump",
        )
        self.assertLessEqual(
            len(re.findall(re.escape(OPENING_LINE), text)),
            1,
            msg="ADR-0006 S3 Success: accepted draft must not endlessly repeat one opening line",
        )

    def test_adr0006_s3_conflict_keep_original_into_merge(self):
        """ADR-0006 S3 Conflict (keep-original): EN / not-configured / low-conf kept; merge+scrub; EN prose."""
        from spejder.managers.language_manager.detection import (
            translation_source_language,
        )

        profile = self._profile("da")  # only Danish configured as translation source
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)

        en_job = _insert_applied(
            self.db_path, "https://example.com/s3-keep-en", company="KeepEnCo"
        )
        uk_job = _insert_applied(
            self.db_path, "https://example.com/s3-keep-uk", company="KeepUkCo"
        )
        low_job = _insert_applied(
            self.db_path, "https://example.com/s3-keep-low", company="KeepLowCo"
        )
        sibling = _insert_applied(
            self.db_path, "https://example.com/s3-keep-sibling", company="KeepSibCo"
        )
        _force_cover_letter(self.db_path, en_job, KEEP_EN_LETTER, when)
        _force_cover_letter(self.db_path, uk_job, KEEP_UK_LETTER, when)
        _force_cover_letter(self.db_path, low_job, KEEP_LOWCONF_LETTER, when)
        _force_cover_letter(
            self.db_path,
            sibling,
            (
                f"{KEEP_SIBLING_DA_RAW}\n"
                f"Email {PREP_CONTACT}.\n"
                f"I am applying for {PREP_ROLE}."
            ),
            when,
        )

        translate_calls: list[str] = []

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del translation_cache
            body = text or ""
            translate_calls.append(body)
            source = translation_source_language(
                " ".join(body.split()),
                runtime_profile=runtime_profile,
            )
            if source is None:
                return body  # keep-original / treat-as-English path
            # Force-translate path for configured source at threshold.
            out = body
            if "KEEP_SIBLING_DA_MARKER" in out:
                out = out.replace(KEEP_SIBLING_DA_RAW, KEEP_SIBLING_DA_EN)
            if KEEP_EN_MARKER in out or KEEP_UK_MARKER in out or KEEP_LOWCONF_MARKER in out:
                # Would wrongly rewrite kept letters if force-translated.
                out = f"FORCE_TRANSLATED({out})"
            return out

        def _generate(prompt, max_tokens=0, **_kwargs):
            del max_tokens, _kwargs
            if "PROCESSED LETTER ACCENTS:" in prompt:
                accent = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]
                return f"I bring cross-team reliability. {accent}"
            return "I bring cross-team reliability across products."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        detector_p = _patch_content_aware_detector()
        detector_p.start()
        patchers = _start_translate_patches(_fake_translate)
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        finally:
            for p in reversed(patchers):
                p.stop()
            detector_p.stop()

        prompt = self._prompt(llm)
        self.assertIn("PROCESSED LETTER ACCENTS:", prompt)
        accent_feed = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]

        # Kept into merge as English path (not force-translated, not dropped).
        for marker in (KEEP_EN_MARKER, KEEP_UK_MARKER, KEEP_LOWCONF_MARKER):
            self.assertIn(
                marker,
                accent_feed,
                msg=(
                    "ADR-0006 S3 Conflict (keep-original): that letter’s original text "
                    f"is kept into the merge as the English path ({marker})"
                ),
            )
            self.assertNotIn(
                f"FORCE_TRANSLATED(",
                accent_feed,
                msg=(
                    "ADR-0006 S3 Conflict (keep-original): not force-translated "
                    f"({marker})"
                ),
            )
        # Sibling still translates; merge + scrub still run.
        self.assertIn(
            "KEEP_SIBLING_EN_MARKER",
            accent_feed,
            msg="ADR-0006 S3 Conflict (keep-original): other letters may still translate",
        )
        self.assertNotIn("KEEP_SIBLING_DA_MARKER", accent_feed)
        self.assertNotIn(
            PREP_CONTACT,
            accent_feed,
            msg="ADR-0006 S3 Conflict (keep-original): merge and scrub still run",
        )

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        self.assertRegex(
            text,
            r"(?i)\bI\b",
            msg="ADR-0006 S3 Conflict (keep-original): accepted draft first-person",
        )
        self.assertRegex(
            text,
            r"(?is)\bI\b.+\b(the|and|to|of|my|with|across|reliability|products?|teams?)\b",
            msg=(
                "ADR-0006 S3 Conflict (keep-original): accepted draft English "
                "first-person free prose"
            ),
        )

    def test_adr0006_s3_conflict_mixed_within_letter_whole_letter_translate(self):
        """ADR-0006 S3 Conflict (mixed-within-letter): whole-letter unit; no mixed keep/translate."""
        from spejder.managers.language_manager.detection import (
            translation_source_language,
        )

        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        mixed_job = _insert_applied(
            self.db_path, "https://example.com/s3-mixed-within", company="MixedWithinCo"
        )
        _force_cover_letter(self.db_path, mixed_job, MIXED_WITHIN_LETTER, when)

        translate_calls: list[str] = []

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del translation_cache
            body = text or ""
            translate_calls.append(body)
            source = translation_source_language(
                " ".join(body.split()),
                runtime_profile=runtime_profile,
            )
            if source is None:
                return body  # keep-original / treat-as-English path
            out = body
            if "MIXED_DA_MARKER" in out:
                out = out.replace(MIXED_DA_LINE, MIXED_DA_EN)
            return out

        def _generate(prompt, max_tokens=0, **_kwargs):
            del max_tokens, _kwargs
            if "PROCESSED LETTER ACCENTS:" in prompt:
                accent = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]
                return f"I integrate platform work end to end. {accent}"
            return "I integrate platform work end to end."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        detector_p = _patch_content_aware_detector()
        detector_p.start()
        patchers = _start_translate_patches(_fake_translate)
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        finally:
            for p in reversed(patchers):
                p.stop()
            detector_p.stop()

        prompt = self._prompt(llm)
        self.assertIn("PROCESSED LETTER ACCENTS:", prompt)
        accent_feed = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]

        # Then: processed accent feed contains none of that letter’s original
        # configured-source-language markers.
        self.assertNotIn(
            "MIXED_DA_MARKER",
            accent_feed,
            msg=(
                "ADR-0006 S3 Conflict (mixed-within-letter): After Generate or Update accept, "
                "the processed accent feed for that letter contains none of that letter’s "
                "original configured-source-language markers"
            ),
        )
        self.assertIn("MIXED_EN_FROM_DA", accent_feed)

        # Whole-letter decision: one translate unit with both DA and EN lines together.
        whole_letter_calls = [
            c
            for c in translate_calls
            if "MIXED_DA_MARKER" in c and "MIXED_EN_LINE_MARKER" in c
        ]
        self.assertTrue(
            whole_letter_calls,
            msg=(
                "ADR-0006 S3 Conflict (mixed-within-letter): that letter’s English lines "
                "were not handled via the keep-original / treat-as-English path while only "
                "its configured-source lines were translated (no mixed translate-some / "
                "keep-other treatment of that same letter) — whole letter must be one "
                "translate unit"
            ),
        )

        # Explicit mixed-treatment guard (per-line LID symptom).
        da_only_calls = [
            c
            for c in translate_calls
            if "MIXED_DA_MARKER" in c and "MIXED_EN_LINE_MARKER" not in c
        ]
        en_only_calls = [
            c
            for c in translate_calls
            if "MIXED_EN_LINE_MARKER" in c and "MIXED_DA_MARKER" not in c
        ]
        self.assertFalse(
            bool(da_only_calls) and bool(en_only_calls),
            msg=(
                "ADR-0006 S3 Conflict (mixed-within-letter): no mixed translate-some / "
                "keep-other treatment of that same letter"
            ),
        )

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        self.assertNotIn("MIXED_DA_MARKER", text)
        self.assertRegex(
            text,
            r"(?is)\bI\b.+\b(the|and|to|of|my|with|platform|end)\b",
            msg=(
                "ADR-0006 S3 Conflict (mixed-within-letter): accepted draft English "
                "first-person free prose"
            ),
        )

    def test_adr0006_s3_failure_prep_empties_usable_letters_hard_refuse(self):
        """ADR-0006 S3 Failure: non-empty letters prep to nothing → hard refuse; no CV/Have-only draft."""
        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        # Non-empty cover-letter text before prep; scrub leaves only contacts/employer/role fluff.
        job = _insert_applied(
            self.db_path, "https://example.com/s3-prep-empty", company=EMPLOYER_E
        )
        _force_cover_letter(
            self.db_path,
            job,
            (
                f"Dear Hiring Manager at {EMPLOYER_E},\n"
                f"Email {CONTACT_C}.\n"
                f"I am applying for {ROLE_STRING_R}.\n"
            ),
            when,
        )

        llm = _mock_llm("I am a CV/Have-only Self-introduction that must not be accepted.")

        # Absent committed + absent date
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
        with self.assertRaises(Exception) as ctx_absent:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            "",
            msg="ADR-0006 S3 Failure: committed Self-introduction stays absent",
        )
        self.assertIsNone(
            bp.last_generated_day(SI_BLOCK, profile),
            msg="ADR-0006 S3 Failure: last-generated date stays absent",
        )
        err_absent = str(ctx_absent.exception)
        self.assertTrue(
            err_absent,
            msg="ADR-0006 S3 Failure: error must be shown on the block",
        )
        self.assertNotEqual(
            bp.load_block_text(SI_BLOCK, profile),
            "I am a CV/Have-only Self-introduction that must not be accepted.",
        )

        # Present committed + date D — same refuse; no CV/Have-only success draft.
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Saved self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        with self.assertRaises(Exception) as ctx_present:
            bp.prepare_update(SI_BLOCK, self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "Saved self-introduction")
        self.assertEqual(bp.last_generated_day(SI_BLOCK, profile), d)
        err_present = str(ctx_present.exception)
        self.assertTrue(
            err_present,
            msg="ADR-0006 S3 Failure: error must be shown on the block when committed exists",
        )
        self.assertNotEqual(
            bp.load_block_text(SI_BLOCK, profile),
            "I am a CV/Have-only Self-introduction that must not be accepted.",
            msg="ADR-0006 S3 Failure: no CV/Have-only Self-introduction saved",
        )


# ---------------------------------------------------------------------------
# S4 — Self-introduction result contract
# ---------------------------------------------------------------------------


class Adr0006S4ResultContractTest(_Adr0006Case):
    def test_adr0006_s4_success_prompt_contract_and_accepted_shape(self):
        """ADR-0006 S4 Success: prompt carries contract cues; accepted EN first-person; no role heading."""
        profile = self._profile("da")
        bp = _bootstrap()
        _write(self.portrait_path, "Prior SI")
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 5, 1))
        job = _insert_applied(self.db_path, "https://example.com/s4-role", company="TargetCo")
        _force_cover_letter(
            self.db_path,
            job,
            f"Applying for {TARGET_ROLE} at TargetCo. Collaborative APIs.",
        )

        def _generate(prompt, max_tokens=0, **_kwargs):
            # Unconstrained model may emit fixture role/employer as a heading and
            # third-person prose — product must enforce accepted shape.
            return (
                f"## {TARGET_ROLE} at TargetCo\n"
                "The applicant builds APIs and collaborates across teams."
            )

        llm = MagicMock()
        llm.generate.side_effect = _generate
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        # Purpose AND soft chat-context are both required (not OR'd together).
        self.assertRegex(
            prompt,
            r"(?i)cover.?letter|bootstrap|purpose",
            msg="ADR-0006 S4: prompt must state purpose",
        )
        self.assertRegex(
            prompt,
            r"(?i)chat context|usable as chat|paste",
            msg="ADR-0006 S4: prompt must state soft usable-as-chat-context",
        )
        cues = (
            r"(?i)maximum[- ]wide|any position|no role[- ]conditioned|not role[- ]specific",
            r"(?i)not want|exclud|without want|without feedback|letter accents",
            r"(?i)credib|prefer|outrank|CV|Have",
            r"(?i)first[- ]person",
            r"(?i)free prose|prose",
        )
        for pattern in cues:
            self.assertRegex(prompt, pattern, msg=f"ADR-0006 S4: missing contract cue {pattern}")
        self.assertNotRegex(prompt, r"(?i)\b\d{2,4}\s*words?\b|\bword count\b|\bmax(?:imum)?\s+\d+\s+words?\b")
        # Accept whatever draft prepare returned; product must enforce shape on accept/persist.
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        text = bp.load_block_text(SI_BLOCK, profile)
        self.assertRegex(
            text,
            r"(?i)\bI\b",
            msg="ADR-0006 S4: accepted text must be first-person",
        )
        self.assertRegex(
            text,
            r"[A-Za-z]{3,}",
            msg="ADR-0006 S4: accepted text must be English prose",
        )
        self.assertNotRegex(
            text,
            rf"(?im)^\s*#+\s*.*{re.escape(TARGET_ROLE)}",
            msg="ADR-0006 S4: no section heading naming fixture target role",
        )
        self.assertNotRegex(
            text,
            rf"(?im)^\s*#+\s*.*TargetCo",
            msg="ADR-0006 S4: no section heading naming fixture employer TargetCo",
        )
        self.assertNotRegex(text, rf"(?im)^\s*{re.escape(TARGET_ROLE)}\s*$")
        self.assertNotRegex(text, r"(?im)^\s*TargetCo\s*$")

    def test_adr0006_s4_failure_no_separate_job_targeted_letter_artifact(self):
        """ADR-0006 S4 Failure: only SI committed text (+ date) change among letter-like outputs."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 1)
        _write(self.portrait_path, "Prior SI")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        job = _insert_applied(self.db_path, "https://example.com/s4-fail", company="TargetCo")
        letter = f"Applying for {TARGET_ROLE}."
        _force_cover_letter(self.db_path, job, letter)
        before_letters = {}
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("SELECT id, cover_letter FROM jobs")
            before_letters = {int(r[0]): r[1] for r in cur.fetchall()}
        finally:
            conn.close()
        llm = _mock_llm("I am an engineer who collaborates widely.")
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("SELECT id, cover_letter FROM jobs")
            after_letters = {int(r[0]): r[1] for r in cur.fetchall()}
        finally:
            conn.close()
        self.assertEqual(after_letters, before_letters)
        # No sibling job-targeted cover-letter artifact beside generated texts.
        for name in os.listdir(self.tmpdir):
            lower = name.lower()
            if "cover" in lower and "letter" in lower and name.endswith(".txt"):
                self.fail(
                    f"ADR-0006 S4 Failure: unexpected cover-letter artifact {name}"
                )


# ---------------------------------------------------------------------------
# S5 — Reflection Update vs Generate; report-driven visible text
# (superseded by ADR-0008 S1 — tests removed; see
# test_adr0008_reflection_no_invented_bucket.py)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# S6 — Reflection report artifact
# ---------------------------------------------------------------------------


class Adr0006S6ReflectionReportArtifactTest(_Adr0006Case):
    def test_adr0006_s6_success_report_persisted_as_text_artifact_not_db_not_ui(self):
        """ADR-0006 S6 Success: accept persists countable report text artifact; not DB; not UI."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.save_block_text("reflection", profile, "Prior")
        bp.set_last_generated_day("reflection", profile, date(2026, 6, 1))
        fb = _insert_applied(self.db_path, "https://example.com/s6-fb")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, "interest: observability")
        visible = "## observability\nReflection on observability growth.\n"
        llm = _mock_llm(visible)
        result = bp.prepare_generate("reflection", self.db_path, profile, llm)
        bp.accept_block("reflection", profile, result["draft"])
        report = _load_reflection_report(bp, profile)
        self.assertTrue(report.strip(), "ADR-0006 S6: report artifact must be non-empty")
        self.assertRegex(report, r"(?i)count|\d+")
        self.assertFalse(
            _db_contains_text(self.db_path, report.strip()[:80]),
            msg="ADR-0006 S6: report must not be stored in the database",
        )
        visible_text = bp.load_block_text("reflection", profile)
        html = _render_portrait_page(self.tmpdir, profile)
        panel = html[html.index('id="panel-portrait"') :]
        # Report must not appear on the Portrait UI (always checked — not gated on a
        # fixed banner string). Every report line absent from visible Reflection
        # must also be absent from the panel.
        report_only_lines = [
            ln.strip()
            for ln in report.splitlines()
            if ln.strip() and ln.strip() not in visible_text
        ]
        self.assertTrue(
            report_only_lines,
            msg="ADR-0006 S6: report must contain content distinct from visible Reflection",
        )
        for line in report_only_lines:
            self.assertNotIn(
                line,
                panel,
                msg="ADR-0006 S6: technical report must not be shown on the Portrait page UI",
            )

    def test_adr0006_s6_failure_copy_is_visible_textarea_not_report(self):
        """ADR-0006 S6 Failure that matters: Reflection Copy = visible textarea, not report."""
        profile = self._profile("da")
        bp = _bootstrap()
        report_body = (
            "TECHNICAL ANALYSIS REPORT\n"
            "interest_area observability count=3\n"
            "REPORT_ONLY_MARKER_XYZ\n"
        )
        _write(os.path.join(self.tmpdir, "reflection_report.txt"), report_body)
        path_fn = getattr(bp, "reflection_report_path", None)
        if callable(path_fn):
            _write(path_fn(profile), report_body)
        visible = "## observability\nVisible reflection prose only.\n"
        bp.save_block_text("reflection", profile, visible)
        chrome = bp.chrome_state("reflection", profile, textarea=visible)
        self.assertEqual(chrome["copy_text"], visible)
        self.assertNotIn("REPORT_ONLY_MARKER_XYZ", chrome["copy_text"])
        self.assertNotEqual(chrome["copy_text"], report_body)


# ---------------------------------------------------------------------------
# S7 — Boundaries with Voice; L1/L2 chrome independence
# ---------------------------------------------------------------------------


class Adr0006S7VoiceBoundaryTest(_Adr0006Case):
    def test_adr0006_s7_success_si_or_reflection_leaves_voice_unchanged(self):
        """ADR-0006 S7 Success: SI/Reflection accept leaves Voice L text, date, mining exclusions."""
        profile = self._profile("da")
        bp = _bootstrap()
        d_voice = date(2026, 1, 1)
        bp.save_block_text("voice:da", profile, "Voice committed before")
        bp.set_last_generated_day("voice:da", profile, d_voice)
        _write(self.portrait_path, "SI prior")
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 5, 1))
        job = _insert_applied(self.db_path, "https://example.com/s7-si", company="EvilCorpE")
        _force_cover_letter(
            self.db_path,
            job,
            "Dear EvilCorpE, role R-FACT, contact@example-c.test. Collaborative tone.",
        )
        llm = _mock_llm("I am a broad collaborator.")
        bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        bp.accept_block(SI_BLOCK, profile, "I am a broad collaborator.")
        self.assertEqual(bp.load_block_text("voice:da", profile), "Voice committed before")
        self.assertEqual(bp.last_generated_day("voice:da", profile), d_voice)
        # Voice mining exclusions still strip E/R/C on a subsequent Voice Generate.
        llm_v = MagicMock()

        def _voice_gen(prompt, max_tokens=0, **_kwargs):
            return "I open clearly and close with confident collaboration."

        llm_v.generate.side_effect = _voice_gen
        with _patch_confident_detector("da"):
            voice_result = bp.prepare_generate("voice:da", self.db_path, profile, llm_v)
        voice_prompt = self._prompt(llm_v)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            self.assertNotIn(token, voice_prompt)
            self.assertNotIn(token, voice_result["draft"])

    def test_adr0006_s7_conflict_l1_accept_leaves_l2(self):
        """ADR-0006 S7 Conflict: L1 accept updates only L1; L2 chrome not invoked."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        bp.save_block_text("voice:da", profile, "Danish committed")
        bp.save_block_text("voice:uk", profile, "Ukrainian committed")
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        bp.set_last_generated_day("voice:uk", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/s7-l1")
        _force_cover_letter(self.db_path, job, "Dansk tekst til stemme")
        llm = _mock_llm("New Danish only")
        with patch.object(bp, "prepare_update", wraps=bp.prepare_update) as wrapped:
            result = bp.prepare_update("voice:da", self.db_path, profile, llm)
            self.assertIn("diff-line", result["diff_html"])
            for call in wrapped.call_args_list:
                block = call.args[0] if call.args else call.kwargs.get("block_id")
                self.assertNotEqual(block, "voice:uk")
        bp.accept_block("voice:da", profile, "New Danish only")
        self.assertEqual(bp.load_block_text("voice:da", profile), "New Danish only")
        self.assertEqual(bp.load_block_text("voice:uk", profile), "Ukrainian committed")

    def test_adr0006_s7_failure_l1_decline_leaves_both(self):
        """ADR-0006 S7 Failure that matters: L1 decline leaves L1 and L2 committed."""
        profile = self._profile("da", "uk")
        bp = _bootstrap()
        bp.save_block_text("voice:da", profile, "Danish committed")
        bp.save_block_text("voice:uk", profile, "Ukrainian committed")
        bp.set_last_generated_day("voice:da", profile, date(2026, 1, 1))
        job = _insert_applied(self.db_path, "https://example.com/s7-l1-decline")
        _force_cover_letter(self.db_path, job, "Dansk tekst")
        llm = _mock_llm("Draft DA")
        bp.prepare_generate("voice:da", self.db_path, profile, llm)
        self.assertEqual(bp.load_block_text("voice:da", profile), "Danish committed")
        self.assertEqual(bp.load_block_text("voice:uk", profile), "Ukrainian committed")

    def test_adr0006_s7_failure_voice_mining_rules_unchanged(self):
        """ADR-0006 S7 Failure: Voice mining, insufficient placeholder, and day-window still as ADR-0003."""
        profile = self._profile("da")
        bp = _bootstrap()
        # Insufficient → sorry placeholder (still-accepted ADR-0003 Voice behavior).
        result = bp.prepare_generate("voice:da", self.db_path, profile, _mock_llm("x"))
        self.assertEqual(
            result["draft"],
            "Sorry — there isn’t enough data right now to say something specific.",
        )
        job = _insert_applied(self.db_path, "https://example.com/s7-mine", company="EvilCorpE")
        _force_cover_letter(
            self.db_path,
            job,
            "Dear EvilCorpE hiring team, role R-FACT. Email contact@example-c.test. "
            "I structure letters with a clear opening and confident close.",
        )

        def _generate(prompt, max_tokens=0, **_kwargs):
            return "I open clearly and close with confident collaboration."

        llm = MagicMock()
        llm.generate.side_effect = _generate
        with _patch_confident_detector("da"):
            mined = bp.prepare_generate("voice:da", self.db_path, profile, llm)
        prompt = self._prompt(llm)
        for token in ("EvilCorpE", "R-FACT", "contact@example-c.test"):
            self.assertNotIn(token, prompt)
            self.assertNotIn(token, mined["draft"])

        # Voice day-window (still-accepted ADR-0003): Update includes only on/after-D.
        d = date(2026, 4, 10)
        bp.save_block_text("voice:da", profile, "Prior voice")
        bp.set_last_generated_day("voice:da", profile, d)
        before = _insert_applied(self.db_path, "https://example.com/s7-day-before", company="BeforeCo")
        after = _insert_applied(self.db_path, "https://example.com/s7-day-after", company="AfterCo")
        _force_cover_letter(
            self.db_path,
            before,
            "BEFORE_D_LETTER med dansk tone og samarbejde.",
            datetime(2026, 4, 1, tzinfo=timezone.utc),
        )
        _force_cover_letter(
            self.db_path,
            after,
            "ON_OR_AFTER_D_LETTER med dansk tone og samarbejde.",
            datetime(2026, 4, 10, 15, 0, tzinfo=timezone.utc),
        )
        llm_day = _mock_llm("Updated voice")
        with _patch_confident_detector("da"):
            bp.prepare_update("voice:da", self.db_path, profile, llm_day)
        day_prompt = self._prompt(llm_day)
        self.assertIn("ON_OR_AFTER_D_LETTER", day_prompt)
        self.assertNotIn("BEFORE_D_LETTER", day_prompt)
        self.assertRegex(day_prompt, r"(?i)preserve|minimal")


if __name__ == "__main__":
    unittest.main()
