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

ADR-0006 S8 — CV corpus from plain text or PDF (extract success; Empty A / Failure A
empty/missing/unusable CV; Empty B / Failure B missing PDF tooling on an existing
PDF; Conflict absent-.pdf-path + tooling missing) lives in
``Adr0006S8CvPlainTextOrPdfTest`` below. Empty B also covers the dashboard
Generate/Update path: soft_note must appear in shared `.block-status` (JS assigns
it; API JSON alone is not enough).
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

from fastapi.testclient import TestClient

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
from spejder.server import create_app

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
VOICE_SORRY = "Sorry — there isn’t enough data right now to say something specific."


def _voice_status_text(result: dict | None = None, chrome: dict | None = None) -> str:
    """Operator-visible status from a Voice prepare payload and/or chrome (ADR-0003 status-only)."""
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


def _voice_card_status_from_page(page_html: str, lang: str = "da") -> str:
    """Shared .block-status text inside the voice:{lang} card on the Portrait page."""
    marker = f'data-block="voice:{lang}"'
    start = page_html.find(marker)
    if start < 0:
        start = page_html.lower().find(marker.lower())
    if start < 0:
        return ""
    tail = page_html[start:]
    end = re.search(r"</article>", tail, flags=re.I)
    card = tail[: end.end()] if end else tail
    match = re.search(
        r'<span\b[^>]*\bclass="[^"]*\b(?:portrait-status|block-status)\b[^"]*"[^>]*>(.*?)</span>',
        card,
        flags=re.I | re.S,
    )
    return match.group(1).strip() if match else ""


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
LETTER_THANKS = "Thank you for your consideration THANKS_MARKER."
LETTER_REGARDS = "Best regards, REGARDS_MARKER"
LETTER_PLACEHOLDER = "[Your Name] PLACEHOLDER_MARKER"
# ADR-0006 S4: assistant chrome / letter-to-employer tone sample symptoms (Decision 5–6).
ASSISTANT_CHROME_UPDATED = "Here is your updated text"
ASSISTANT_CHROME_ADJUST = "Feel free to adjust"
LETTER_TONE_LOOK_FORWARD = "I look forward to hearing from you"
LETTER_TONE_WELL_SUITED = "well-suited for this role"
_S4_ASSISTANT_LETTER_CHROME_SAMPLES = (
    ASSISTANT_CHROME_UPDATED,
    ASSISTANT_CHROME_ADJUST,
    LETTER_TONE_LOOK_FORWARD,
    LETTER_TONE_WELL_SUITED,
)
# Role token that naive mid-word / role-fragment scrub would punch out of "leadership".
PREP_ROLE = "Lead"
PREP_CONTACT = "prep-contact@example-prep.test"
PREP_EMPLOYER = "PrepEmployerCo"
# Short function words an aggressive short-token scrub would wipe.
SHORT_FUNCTION_SPAN = "I am to of a the with my"
KNOWN_FILLER_ACCENT_SLICE = (
    "I work broadly across roles and collaborate with teams."
)

# S3 Conflict (EN keep / omit): language-gate outcomes into the SI accent feed.
KEEP_EN_MARKER = "KEEP_EN_AT_THRESHOLD_MARKER"
OMIT_UK_MARKER = "OMIT_UK_NON_CONFIGURED_MARKER"
OMIT_LOWCONF_MARKER = "OMIT_LOWCONF_BELOW_THRESHOLD_MARKER"
KEEP_EN_LETTER = (
    f"I delivered multi-region failover {KEEP_EN_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
OMIT_UK_LETTER = (
    f"Я побудував розподілені системи {OMIT_UK_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
OMIT_LOWCONF_LETTER = (
    f"Jeg arbejdede med observability {OMIT_LOWCONF_MARKER}.\n"
    f"Email {PREP_CONTACT}."
)
# Other letter that still translates (row: "other letters may still keep or translate").
KEEP_SIBLING_DA_RAW = "Jeg automatiserede release-tog KEEP_SIBLING_DA_MARKER"
KEEP_SIBLING_DA_EN = "I automated the release train KEEP_SIBLING_EN_MARKER"
# S3 Conflict: CV / prior SI employer must survive; letter employer is scrubbed.
E_CV_EMPLOYER = "PriorEmployerEcv"
E_LETTER_EMPLOYER = "LetterOnlyEmployerEl"
# S4 Success: multilingual assistant/instruction chrome (same class as English samples).
ASSISTANT_CHROME_DA = "Her er din opdaterede tekst"
ASSISTANT_CHROME_DE = "Hier ist dein aktualisierter Text"
ASSISTANT_CHROME_FR = "Voici votre texte mis à jour"
_S4_MULTILINGUAL_ASSISTANT_CHROME_SAMPLES = (
    ASSISTANT_CHROME_DA,
    ASSISTANT_CHROME_DE,
    ASSISTANT_CHROME_FR,
)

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
        if OMIT_LOWCONF_MARKER in text:
            return (["__label__da"], [0.3])
        if OMIT_UK_MARKER in text or "Я " in text:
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
        # Fixture: confident English LID (≥ threshold) so seeded accents reach
        # merge after empty-LID omit gate (same as soft-scrub Failure).
        detector_p = _patch_confident_detector(lang="en", confidence=0.95)
        detector_p.start()
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        finally:
            detector_p.stop()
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

    def test_adr0006_s3_success_soft_scrub_always_quality_mine_person_claims(self):
        """ADR-0006 S3 Success: soft scrub + always quality-mine → person-claims feed; SI not letter."""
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
        # Mixed languages; shared stock; unique constructions; contacts/employer;
        # short function words; letter intro/ending/placeholder; applied-for role;
        # "leadership" must survive soft scrub (no role-fragment mid-word holes).
        da_letter = (
            f"{OPENING_LINE}\n{STOCK_PHRASE}\n{DA_UNIQUE_RAW}\n"
            f"Dear Hiring Manager at {PREP_EMPLOYER},\n"
            f"Email {PREP_CONTACT}.\n"
            f"{SHORT_FUNCTION_SPAN} experience shipping platforms.\n"
            f"I am applying for {PREP_ROLE}. My leadership is strong.\n"
            f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
        )
        _force_cover_letter(self.db_path, da_job, da_letter, when)
        _force_cover_letter(
            self.db_path,
            en_a,
            (
                f"{OPENING_LINE}\n{STOCK_PHRASE}\n{UNIQUE_A}\n"
                f"Dear Hiring Manager at {PREP_EMPLOYER},\n"
                f"Email {PREP_CONTACT}.\n"
                f"{SHORT_FUNCTION_SPAN} mentoring across squads.\n"
                f"I am applying for {PREP_ROLE}. My leadership is strong.\n"
                f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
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
                f"{SHORT_FUNCTION_SPAN} characteristics of calm delivery.\n"
                f"I am applying for {PREP_ROLE}. My leadership is strong.\n"
                f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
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
            # Unconstrained model may dump letter chrome / delimiter repeats;
            # product must not accept letter-to-employer shape as SI.
            if "PROCESSED LETTER ACCENTS:" in prompt:
                accent = prompt.split("PROCESSED LETTER ACCENTS:\n", 1)[1]
                return (
                    f"{OPENING_LINE}\n{OPENING_LINE}\n{OPENING_LINE}\n"
                    f"{accent}\n"
                    f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
                )
            return (
                "I collaborate widely across teams.\n"
                f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
            )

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

        # Merge one-by-one into a meta-cover: dedupe stock; keep unique constructions
        # visible via quality-mined person-claims accent feed.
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

        # Always quality-mine → accent feed of person claims; omit intros / roles /
        # standard endings / contacts (not a scrubbed letter dump).
        self.assertNotIn(
            OPENING_LINE,
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit letter intros "
                "from the accent feed"
            ),
        )
        self.assertNotIn(
            PREP_ROLE,
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit applied-for roles "
                "from the accent feed"
            ),
        )
        self.assertNotIn(
            "THANKS_MARKER",
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit standard letter "
                "endings from the accent feed"
            ),
        )
        self.assertNotIn(
            "REGARDS_MARKER",
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit standard letter "
                "endings from the accent feed"
            ),
        )
        self.assertNotIn(
            "PLACEHOLDER_MARKER",
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit placeholders "
                "from the accent feed"
            ),
        )
        self.assertNotIn(
            PREP_CONTACT,
            accent_feed,
            msg=(
                "ADR-0006 S3 Success: always quality-mine must omit contacts "
                "from the accent feed"
            ),
        )
        self.assertNotRegex(
            accent_feed,
            r"(?s)\S.+\n\n---\n\n\S",
            msg=(
                "ADR-0006 S3 Success: accent feed must not be a delimiter-joined "
                "stack of near-identical accent fragments"
            ),
        )

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        # Soft scrub hygiene on required non-empty meta-cover / letter-prep
        # (not optional getattr; not post–quality-mine accent feed).
        from spejder.workflows.bootstrap_blocks_store import load_meta_cover

        meta_cover = load_meta_cover(profile)
        self.assertTrue(
            meta_cover.strip(),
            msg=(
                "ADR-0006 S3 Success: soft scrub hygiene requires a non-empty "
                "persisted meta-cover / letter-prep path"
            ),
        )
        # Soft scrub keeps applied-for role in meta-cover; quality mine drops it
        # from the accent feed (above). Soft scrub still strips contacts/employer.
        self.assertIn(
            PREP_ROLE,
            meta_cover,
            msg=(
                "ADR-0006 S3 Success: soft scrub must not strip role strings as "
                "its job (quality mine owns omitting applied-for roles)"
            ),
        )
        self.assertNotIn(
            PREP_CONTACT,
            meta_cover,
            msg=(
                "ADR-0006 S3 Success: soft scrub strips contacts from the "
                "meta-cover / letter-prep path"
            ),
        )
        self.assertNotIn(
            PREP_EMPLOYER,
            meta_cover,
            msg=(
                "ADR-0006 S3 Success: soft scrub strips employer from the "
                "meta-cover / letter-prep path"
            ),
        )
        for token in ("I", "am", "to", "of", "a", "the", "with", "my"):
            self.assertRegex(
                meta_cover,
                rf"(?i)\b{re.escape(token)}\b",
                msg=(
                    "ADR-0006 S3 Success: soft scrub must not wipe short function "
                    f"words on meta-cover / letter-prep ({token})"
                ),
            )
        self.assertIn(
            "leadership",
            meta_cover,
            msg=(
                "ADR-0006 S3 Success: soft scrub must not punch mid-word holes in "
                "unrelated words on meta-cover (leadership)"
            ),
        )
        self.assertNotIn(
            " ership",
            meta_cover.lower(),
            msg=(
                "ADR-0006 S3 Success: soft scrub must not leave mid-word hole "
                "' ership' on meta-cover"
            ),
        )
        without_leadership = re.sub(
            r"leadership", "", meta_cover, flags=re.IGNORECASE
        ).lower()
        self.assertNotIn(
            "ership",
            without_leadership,
            msg=(
                "ADR-0006 S3 Success: soft scrub must not leave orphan 'ership' "
                "from leadership on meta-cover"
            ),
        )
        self.assertRegex(text, r"(?i)\bI\b", msg="ADR-0006 S3 Success: accepted draft first-person")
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
        self.assertNotRegex(
            text,
            r"(?i)\bthank you for your consideration\b|\bbest regards\b",
            msg=(
                "ADR-0006 S3 Success: accepted draft must not be letter-to-employer "
                "shaped (no thanks/regards chrome)"
            ),
        )
        self.assertNotIn(
            "THANKS_MARKER",
            text,
            msg="ADR-0006 S3 Success: accepted draft has no thanks chrome",
        )
        self.assertNotIn(
            "REGARDS_MARKER",
            text,
            msg="ADR-0006 S3 Success: accepted draft has no regards chrome",
        )
        self.assertNotIn(
            "PLACEHOLDER_MARKER",
            text,
            msg="ADR-0006 S3 Success: accepted draft has no placeholders",
        )
        self.assertNotIn(
            LETTER_PLACEHOLDER,
            text,
            msg="ADR-0006 S3 Success: accepted draft has no placeholders",
        )

    def test_adr0006_s3_conflict_english_at_threshold_kept_as_is(self):
        """ADR-0006 S3 Conflict: EN top label + ≥ threshold → keep as-is into merge; EN prose."""
        from spejder.managers.language_manager.detection import (
            translation_source_language,
        )

        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        en_job = _insert_applied(
            self.db_path, "https://example.com/s3-en-keep", company="EnKeepCo"
        )
        sibling = _insert_applied(
            self.db_path, "https://example.com/s3-en-keep-sib", company="EnKeepSibCo"
        )
        _force_cover_letter(self.db_path, en_job, KEEP_EN_LETTER, when)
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

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del translation_cache
            body = text or ""
            source = translation_source_language(
                " ".join(body.split()),
                runtime_profile=runtime_profile,
            )
            if source is None:
                return body  # EN at threshold stays as-is (not force-translated)
            out = body
            if "KEEP_SIBLING_DA_MARKER" in out:
                out = out.replace(KEEP_SIBLING_DA_RAW, KEEP_SIBLING_DA_EN)
            if KEEP_EN_MARKER in out:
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
        self.assertIn(
            KEEP_EN_MARKER,
            accent_feed,
            msg=(
                "ADR-0006 S3 Conflict (EN keep): that letter’s original text is "
                "kept as-is into the merge (not force-translated)"
            ),
        )
        self.assertNotIn(
            "FORCE_TRANSLATED(",
            accent_feed,
            msg="ADR-0006 S3 Conflict (EN keep): not force-translated",
        )
        self.assertIn(
            "KEEP_SIBLING_EN_MARKER",
            accent_feed,
            msg="ADR-0006 S3 Conflict (EN keep): other letters may still translate",
        )
        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        # Soft scrub on letter-prep / meta-cover (post soft scrub, pre–quality-mine
        # feed). KEEP_EN_LETTER includes PREP_CONTACT — must be gone from meta-cover.
        from spejder.workflows.bootstrap_blocks_store import load_meta_cover

        meta_cover = load_meta_cover(profile)
        self.assertTrue(
            meta_cover.strip(),
            msg=(
                "ADR-0006 S3 Conflict (EN keep): merge, soft scrub, and quality mine "
                "(when meta-cover remains non-empty) still run — meta-cover persisted"
            ),
        )
        self.assertNotIn(
            PREP_CONTACT,
            meta_cover,
            msg=(
                "ADR-0006 S3 Conflict (EN keep): soft scrub still ran — contact "
                "scrubbed from the meta-cover / letter-prep path"
            ),
        )
        self.assertRegex(
            text,
            r"(?is)\bI\b.+\b(the|and|to|of|my|with|across|reliability|products?|teams?)\b",
            msg=(
                "ADR-0006 S3 Conflict (EN keep): accepted draft remains English "
                "first-person free prose"
            ),
        )

    def test_adr0006_s3_conflict_omit_non_english_non_configured_below_threshold(self):
        """ADR-0006 S3 Conflict: non-EN / non-configured / below-threshold → omit from SI accent feed."""
        from spejder.managers.language_manager.detection import (
            translation_source_language,
        )

        profile = self._profile("da")  # only Danish configured as translation source
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)

        uk_job = _insert_applied(
            self.db_path, "https://example.com/s3-omit-uk", company="OmitUkCo"
        )
        low_job = _insert_applied(
            self.db_path, "https://example.com/s3-omit-low", company="OmitLowCo"
        )
        sibling = _insert_applied(
            self.db_path, "https://example.com/s3-omit-sibling", company="OmitSibCo"
        )
        _force_cover_letter(self.db_path, uk_job, OMIT_UK_LETTER, when)
        _force_cover_letter(self.db_path, low_job, OMIT_LOWCONF_LETTER, when)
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

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del translation_cache
            body = text or ""
            source = translation_source_language(
                " ".join(body.split()),
                runtime_profile=runtime_profile,
            )
            # Production still keep-originals when source is None; Dev must omit.
            if source is None:
                return body
            out = body
            if "KEEP_SIBLING_DA_MARKER" in out:
                out = out.replace(KEEP_SIBLING_DA_RAW, KEEP_SIBLING_DA_EN)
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

        # Then: omitted from SI letter-accent feed — original not kept into merge.
        for marker in (OMIT_UK_MARKER, OMIT_LOWCONF_MARKER):
            self.assertNotIn(
                marker,
                accent_feed,
                msg=(
                    "ADR-0006 S3 Conflict (omit): that letter is omitted from the "
                    "Self-introduction letter-accent feed (its original text is not "
                    f"kept into the merge and is not treated as English by default) "
                    f"({marker})"
                ),
            )
        # Remaining kept/translated letters still merge, soft-scrub, quality-mine.
        self.assertIn(
            "KEEP_SIBLING_EN_MARKER",
            accent_feed,
            msg=(
                "ADR-0006 S3 Conflict (omit): remaining kept/translated letters "
                "still merge when meta-cover remains non-empty"
            ),
        )
        self.assertNotIn("KEEP_SIBLING_DA_MARKER", accent_feed)

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        # Soft scrub on remaining letters: meta-cover / letter-prep (same as EN keep).
        from spejder.workflows.bootstrap_blocks_store import load_meta_cover

        meta_cover = load_meta_cover(profile)
        self.assertTrue(
            meta_cover.strip(),
            msg=(
                "ADR-0006 S3 Conflict (omit): remaining kept/translated letters "
                "still soft-scrub into a non-empty meta-cover / letter-prep path"
            ),
        )
        self.assertNotIn(
            PREP_CONTACT,
            meta_cover,
            msg=(
                "ADR-0006 S3 Conflict (omit): soft scrub still runs on remaining "
                "letters — contact scrubbed from meta-cover / letter-prep"
            ),
        )
        for marker in (OMIT_UK_MARKER, OMIT_LOWCONF_MARKER):
            self.assertNotIn(
                marker,
                text,
                msg=(
                    "ADR-0006 S3 Conflict (omit): accepted draft does not contain "
                    f"that omitted letter’s untranslated non-English body ({marker})"
                ),
            )
        self.assertNotIn(
            "Я побудував",
            text,
            msg=(
                "ADR-0006 S3 Conflict (omit): accepted draft does not contain "
                "that omitted letter’s untranslated non-English body"
            ),
        )
        self.assertRegex(
            text,
            r"(?is)\bI\b.+\b(the|and|to|of|my|with|across|reliability|products?|teams?)\b",
            msg=(
                "ADR-0006 S3 Conflict (omit): accepted draft remains English "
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

    def test_adr0006_s3_conflict_no_blanket_employer_scrub_of_cv_or_prior_si(self):
        """ADR-0006 S3 Conflict: letter E/C scrubbed; E_cv from CV/prior SI not blanket-stripped."""
        from spejder.managers.language_manager.detection import (
            translation_source_language,
        )

        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        # CV names E_cv; approved prior SI also names E_cv.
        _write(
            self.cv_path,
            f"Senior Python engineer at {E_CV_EMPLOYER}. {PERSON_TRUTH_P} collaborates on APIs.",
        )
        prior = (
            f"I am {PERSON_TRUTH_P}. I delivered platforms at {E_CV_EMPLOYER}."
        )
        _write(self.portrait_path, prior)
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 5, 1))
        letter_job = _insert_applied(
            self.db_path,
            "https://example.com/s3-ecv-letter",
            company=E_LETTER_EMPLOYER,
        )
        _force_cover_letter(
            self.db_path,
            letter_job,
            (
                f"Dear Hiring Manager at {E_LETTER_EMPLOYER},\n"
                f"Email {CONTACT_C}.\n"
                f"I uniquely care about reliability E_CV_PERSON_CLAIM.\n"
                f"I am applying for {PREP_ROLE}."
            ),
            when,
        )

        def _fake_translate(text, runtime_profile=None, translation_cache=None, **_kwargs):
            del translation_cache
            body = text or ""
            source = translation_source_language(
                " ".join(body.split()),
                runtime_profile=runtime_profile,
            )
            if source is None:
                return body
            return body

        def _generate(prompt, max_tokens=0, **_kwargs):
            del max_tokens, _kwargs
            # Echo CV/prior E_cv so blanket-scrub Then is non-vacuous. Do not rely
            # on draft inject for letter E/C — letter/meta-cover path is inspected
            # below. Chrome scrub coverage stays in S4 tests that inject chrome.
            return (
                f"I am {PERSON_TRUTH_P} and delivered platforms at {E_CV_EMPLOYER}."
            )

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

        draft = result["draft"]
        bp.accept_block(SI_BLOCK, profile, draft)
        text = bp.load_block_text(SI_BLOCK, profile)
        chrome = bp.chrome_state(SI_BLOCK, profile, textarea=text)
        copy_text = chrome["copy_text"]
        # Soft scrub on letter-prep / meta-cover (not post–quality-mine accent feed).
        # Chrome coverage stays in S4; this row is CV/prior E_cv + letter E/C hygiene.
        from spejder.workflows.bootstrap_blocks_store import load_meta_cover

        meta_cover = load_meta_cover(profile)
        self.assertTrue(
            meta_cover.strip(),
            msg=(
                "ADR-0006 S3 Conflict (E_cv): letter prep produces a non-empty "
                "meta-cover after soft scrub"
            ),
        )
        self.assertNotIn(
            E_LETTER_EMPLOYER,
            meta_cover,
            msg=(
                "ADR-0006 S3 Conflict (E_cv): letter prep soft-scrubs E_letter out "
                "of the letter/meta-cover path"
            ),
        )
        self.assertNotIn(
            CONTACT_C,
            meta_cover,
            msg=(
                "ADR-0006 S3 Conflict (E_cv): letter prep soft-scrubs C out of "
                "the letter/meta-cover path"
            ),
        )
        self.assertIn(
            "E_CV_PERSON_CLAIM",
            meta_cover,
            msg=(
                "ADR-0006 S3 Conflict (E_cv): person claims remain on the "
                "meta-cover / letter-prep path after soft scrub"
            ),
        )
        self.assertIn(
            E_CV_EMPLOYER,
            text,
            msg=(
                "ADR-0006 S3 Conflict (E_cv): draft is not blanket-stripped of E_cv "
                "from CV or from the approved prior Self-introduction"
            ),
        )
        self.assertIn(
            E_CV_EMPLOYER,
            copy_text,
            msg=(
                "ADR-0006 S3 Conflict (E_cv): Copy is not blanket-stripped of E_cv "
                "from CV or from the approved prior Self-introduction"
            ),
        )

    def test_adr0006_s3_empty_language_gate_omit_all_continues_with_soft_note_allowed(self):
        """ADR-0006 S3 Empty: language-gate omit-all → omit accents; continue; soft_note allowed."""
        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        uk_job = _insert_applied(
            self.db_path, "https://example.com/s3-omit-all-uk", company="OmitAllUkCo"
        )
        low_job = _insert_applied(
            self.db_path, "https://example.com/s3-omit-all-low", company="OmitAllLowCo"
        )
        _force_cover_letter(self.db_path, uk_job, OMIT_UK_LETTER, when)
        _force_cover_letter(self.db_path, low_job, OMIT_LOWCONF_LETTER, when)

        usable_cv_have_draft = (
            f"I am {PERSON_TRUTH_P} and collaborate broadly across teams."
        )
        llm = _mock_llm(usable_cv_have_draft)
        detector_p = _patch_content_aware_detector()
        detector_p.start()
        try:
            try:
                result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
            except Exception as exc:  # noqa: BLE001 — Then forbids refuse solely for empty accents
                self.fail(
                    "ADR-0006 S3 Empty (omit-all): Update/Generate must not be refused "
                    f"solely for empty accents after language-gate omit-all (got {exc!r})"
                )
        finally:
            detector_p.stop()

        prompt = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt)
        self.assertIn("python", prompt.lower())
        self.assertNotIn(
            "PROCESSED LETTER ACCENTS:",
            prompt,
            msg=(
                "ADR-0006 S3 Empty (omit-all): accents omitted from Self-introduction "
                "write input when language gate omits every letter"
            ),
        )
        for marker in (OMIT_UK_MARKER, OMIT_LOWCONF_MARKER):
            self.assertNotIn(
                marker,
                prompt,
                msg=(
                    "ADR-0006 S3 Empty (omit-all): omitted letter bodies must not "
                    f"reach the write prompt ({marker})"
                ),
            )
        self.assertNotIn(KNOWN_FILLER_ACCENT_SLICE, result["draft"])
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            result["draft"],
            msg=(
                "ADR-0006 S3 Empty (omit-all): accept-ready draft from CV/Have "
                "may be saved"
            ),
        )
        # Soft note that accents were skipped is allowed (not required).
        soft_note = " ".join(
            str(result.get(key) or "")
            for key in ("soft_note", "note", "status", "fit_note", "message")
        )
        if soft_note.strip():
            self.assertRegex(
                soft_note,
                r"(?i)accent",
                msg=(
                    "ADR-0006 S3 Empty (omit-all): when soft_note is present it may "
                    "say accents were skipped"
                ),
            )

    def test_adr0006_s3_empty_letters_present_prep_or_mine_empty_continues_cv_have(self):
        """ADR-0006 S3 Empty: letters present; prep/mine empty → omit accents; continue CV/Have; may save."""
        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        # Non-empty cover-letter text before prep; soft scrub / quality mine leave nothing usable.
        job = _insert_applied(
            self.db_path, "https://example.com/s3-prep-empty", company=EMPLOYER_E
        )
        _force_cover_letter(
            self.db_path,
            job,
            (
                # Non-empty before prep; soft scrub / quality mine leave nothing usable
                # (contacts, employer, applied-for role, letter chrome only).
                f"Dear Hiring Manager at {EMPLOYER_E},\n"
                f"Email {CONTACT_C}.\n"
                f"I am applying for {ROLE_STRING_R}.\n"
            ),
            when,
        )

        usable_cv_have_draft = (
            f"I am {PERSON_TRUTH_P} and collaborate broadly across teams."
        )
        llm = _mock_llm(usable_cv_have_draft)

        # Absent committed + absent date — must continue, not whole-call refuse.
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
        try:
            result_absent = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        except Exception as exc:  # noqa: BLE001 — Then forbids refuse solely for empty accents
            self.fail(
                "ADR-0006 S3 Empty: Update/Generate must not be refused solely for "
                f"empty accents after non-empty letters (got {exc!r})"
            )
        prompt_absent = self._prompt(llm)
        self.assertIn("Senior Python engineer", prompt_absent)
        self.assertIn("python", prompt_absent.lower())
        self.assertNotIn(
            "PROCESSED LETTER ACCENTS:",
            prompt_absent,
            msg=(
                "ADR-0006 S3 Empty: accents omitted from Self-introduction write input "
                "when prep/mine leave nothing usable"
            ),
        )
        self.assertNotIn(KNOWN_FILLER_ACCENT_SLICE, result_absent["draft"])
        bp.accept_block(SI_BLOCK, profile, result_absent["draft"])
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            result_absent["draft"],
            msg="ADR-0006 S3 Empty: accept-ready CV/Have draft may be saved",
        )
        self.assertNotIn(
            KNOWN_FILLER_ACCENT_SLICE,
            bp.load_block_text(SI_BLOCK, profile),
            msg="ADR-0006 S3 Empty: known invented filler for missing accent slice not saved",
        )
        self.assertIsNotNone(bp.last_generated_day(SI_BLOCK, profile))

        # Present committed + date D — same continue on prior+CV/Have.
        d = date(2026, 5, 10)
        _write(self.portrait_path, "Saved self-introduction")
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        llm_update = _mock_llm("Updated from CV and Have without accents.")
        try:
            result_present = bp.prepare_update(
                SI_BLOCK, self.db_path, profile, llm_update
            )
        except Exception as exc:  # noqa: BLE001
            self.fail(
                "ADR-0006 S3 Empty: Update must not be refused solely for empty "
                f"accents when committed exists (got {exc!r})"
            )
        prompt_present = self._prompt(llm_update)
        self.assertIn("Saved self-introduction", prompt_present)
        self.assertIn("Senior Python engineer", prompt_present)
        self.assertNotIn(
            "PROCESSED LETTER ACCENTS:",
            prompt_present,
            msg="ADR-0006 S3 Empty: accents omitted from Update write input",
        )
        self.assertNotIn(KNOWN_FILLER_ACCENT_SLICE, result_present["draft"])
        bp.accept_block(SI_BLOCK, profile, result_present["draft"])
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            result_present["draft"],
            msg="ADR-0006 S3 Empty: accept-ready draft from CV/Have (+ prior) may be saved",
        )
        self.assertNotIn(
            KNOWN_FILLER_ACCENT_SLICE,
            bp.load_block_text(SI_BLOCK, profile),
        )
        # Soft note that accents were skipped is allowed (not required).
        soft_note = " ".join(
            str(result_present.get(key) or "")
            for key in ("soft_note", "note", "status", "fit_note", "message")
        )
        del soft_note

    def test_adr0006_s3_failure_soft_scrub_keeps_short_words_copy_no_e_c(self):
        """ADR-0006 S3 Failure: soft scrub keeps short words / no mid-word holes; Copy no E/C; no filler."""
        profile = self._profile("da")
        bp = _bootstrap()
        when = datetime(2026, 5, 10, 12, 0, tzinfo=timezone.utc)
        job = _insert_applied(
            self.db_path, "https://example.com/s3-soft-scrub-fail", company="SoftScrubCo"
        )
        # Short function words + role fragment that aggressive scrub would wipe / punch;
        # employer E and contact C must leave Copy.
        _force_cover_letter(
            self.db_path,
            job,
            (
                f"Dear Hiring Manager at {EMPLOYER_E},\n"
                f"Email {CONTACT_C}.\n"
                f"{SHORT_FUNCTION_SPAN} calm delivery interests.\n"
                f"I am applying for {ROLE_STRING_R}. My leadership is strong.\n"
                f"I uniquely care about reliability FAILURE_PERSON_CLAIM.\n"
            ),
            when,
        )

        def _generate(prompt, max_tokens=0, **_kwargs):
            del max_tokens, _kwargs
            # Put E and C on the draft path so Copy would contain them unless soft scrub
            # strips them (vacuous pass if the mock never emits E/C).
            parts = [
                f"I am {PERSON_TRUTH_P} with strong leadership.",
                f"I collaborated at {EMPLOYER_E}.",
                f"Reach me at {CONTACT_C}.",
            ]
            if "FAILURE_PERSON_CLAIM" in prompt or "leadership" in prompt.lower():
                parts.append("I uniquely care about reliability.")
            # If scrub punched holes or wiped short words into the write input,
            # surface a hole so the Then can fail.
            if " ership" in prompt.lower() or "ership" in re.sub(
                r"leadership", "", prompt, flags=re.IGNORECASE
            ).lower():
                parts.append("ership")
            return " ".join(parts)

        llm = MagicMock()
        llm.generate.side_effect = _generate
        # Fixture: confident English LID (≥ threshold) so the letter is kept into
        # merge/soft scrub (empty/failed LID would omit and empty meta-cover).
        detector_p = _patch_confident_detector(lang="en", confidence=0.95)
        detector_p.start()
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        finally:
            detector_p.stop()
        draft = result["draft"]
        self.assertNotIn(KNOWN_FILLER_ACCENT_SLICE, draft)
        # Mock put E/C on the draft/feed path; soft scrub must strip them or Copy fails.
        bp.accept_block(SI_BLOCK, profile, draft)
        # Soft scrub hygiene on required meta-cover / letter-prep (short words /
        # no mid-word holes). Copy letter-derived E/C stays a Copy outcome below.
        from spejder.workflows.bootstrap_blocks_store import load_meta_cover

        meta_cover = load_meta_cover(profile)
        self.assertTrue(
            meta_cover.strip(),
            msg=(
                "ADR-0006 S3 Failure: soft scrub hygiene requires a non-empty "
                "persisted meta-cover / letter-prep path"
            ),
        )
        for token in ("I", "am", "to", "of", "a", "the", "with", "my"):
            self.assertRegex(
                meta_cover,
                rf"(?i)\b{re.escape(token)}\b",
                msg=(
                    "ADR-0006 S3 Failure: soft scrub must not wipe short function "
                    f"words on meta-cover / letter-prep ({token})"
                ),
            )
        self.assertIn(
            "leadership",
            meta_cover,
            msg=(
                "ADR-0006 S3 Failure: soft scrub must not punch mid-word holes in "
                "unrelated words on meta-cover (leadership)"
            ),
        )
        self.assertNotIn(" ership", meta_cover.lower())
        without_leadership = re.sub(
            r"leadership", "", meta_cover, flags=re.IGNORECASE
        ).lower()
        self.assertNotIn(
            "ership",
            without_leadership,
            msg=(
                "ADR-0006 S3 Failure: soft scrub must not leave orphan 'ership' "
                "on meta-cover / letter-prep"
            ),
        )
        chrome = bp.chrome_state(SI_BLOCK, profile, textarea=draft)
        copy_text = chrome["copy_text"]
        self.assertNotIn(
            EMPLOYER_E,
            copy_text,
            msg=(
                "ADR-0006 S3 Failure: Copy must not contain letter-derived employer E"
            ),
        )
        self.assertNotIn(
            CONTACT_C,
            copy_text,
            msg=(
                "ADR-0006 S3 Failure: Copy must not contain letter-derived contact C"
            ),
        )
        self.assertNotIn(
            KNOWN_FILLER_ACCENT_SLICE,
            bp.load_block_text(SI_BLOCK, profile),
            msg="ADR-0006 S3 Failure: known invented filler must not be shown or saved",
        )


# ---------------------------------------------------------------------------
# S4 — Self-introduction result contract
# ---------------------------------------------------------------------------


class Adr0006S4ResultContractTest(_Adr0006Case):
    def test_adr0006_s4_success_prompt_contract_and_accepted_shape(self):
        """ADR-0006 S4 Success: prompt forbids letter/assistant chrome; draft+diff are SI only."""
        profile = self._profile("da")
        bp = _bootstrap()
        _write(self.portrait_path, "Prior SI")
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 5, 1))
        job = _insert_applied(self.db_path, "https://example.com/s4-role", company="TargetCo")
        _force_cover_letter(
            self.db_path,
            job,
            (
                f"Applying for {TARGET_ROLE} at TargetCo. Collaborative APIs.\n"
                f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
            ),
        )

        def _generate(prompt, max_tokens=0, **_kwargs):
            # Unconstrained model may emit fixture role/employer as a heading,
            # letter chrome, placeholders, assistant chrome / letter tone
            # (English and multilingual equivalents), and third-person prose —
            # product must scrub draft+diff to SI content after widened scrub.
            return (
                f"{ASSISTANT_CHROME_UPDATED}\n"
                f"{ASSISTANT_CHROME_DA}\n"
                f"{ASSISTANT_CHROME_DE}\n"
                f"{ASSISTANT_CHROME_FR}\n"
                f"## {TARGET_ROLE} at TargetCo\n"
                "The applicant builds APIs and collaborates across teams.\n"
                f"{ASSISTANT_CHROME_ADJUST}\n"
                f"{LETTER_TONE_LOOK_FORWARD}\n"
                f"I am {LETTER_TONE_WELL_SUITED}.\n"
                f"{LETTER_THANKS}\n{LETTER_REGARDS}\n{LETTER_PLACEHOLDER}"
            )

        llm = MagicMock()
        llm.generate.side_effect = _generate
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        # Scrub symptom first: draft + prior-vs-draft diff must be SI content only
        # after widened chrome / instruction scrub (English + multilingual samples).
        draft = result["draft"]
        diff_html = result["diff_html"]
        for sample in (
            *_S4_ASSISTANT_LETTER_CHROME_SAMPLES,
            *_S4_MULTILINGUAL_ASSISTANT_CHROME_SAMPLES,
        ):
            self.assertNotIn(
                sample,
                draft,
                msg=(
                    "ADR-0006 S4 Success: draft after widened chrome / instruction "
                    "scrub must be Self-introduction content only (absent sample "
                    f"chrome {sample!r}, including multilingual equivalents)"
                ),
            )
            self.assertNotIn(
                sample,
                diff_html,
                msg=(
                    "ADR-0006 S4 Success: line-level prior-vs-draft diff must be "
                    "Self-introduction content only after widened chrome / "
                    f"instruction scrub (absent sample chrome {sample!r})"
                ),
            )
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
        # Instruction block only — letter corpus may contain thanks/regards/placeholders
        # as source text; forbid cues must be model instructions, not corpus matches.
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
            r"(?i)(?:\bdo not\b|\bdon't\b|\bmust not\b|\bnever\b|\bforbid|\bavoid\b|"
            r"\bnot a\b).{0,100}"
            r"(?:letter[- ]to[- ]employer|cover letter to(?: an)? employer|"
            r"letter to an employer|employer letter|letter form)",
            msg=(
                "ADR-0006 S4 Success: prompt instructions must forbid "
                "letter-to-employer form (corpus letter text alone is not enough)"
            ),
        )
        self.assertRegex(
            instruction,
            r"(?i)(?:\bdo not\b|\bdon't\b|\bmust not\b|\bnever\b|\bforbid|\bavoid\b|"
            r"\bwithout\b|\bno\b).{0,100}"
            r"(?:thanks|regards|letter ending|letter chrome|sign[- ]?off|"
            r"standard (?:letter )?ending)",
            msg=(
                "ADR-0006 S4 Success: prompt instructions must forbid standard "
                "letter endings/chrome (corpus thanks/regards alone is not enough)"
            ),
        )
        self.assertRegex(
            instruction,
            r"(?i)(?:\bdo not\b|\bdon't\b|\bmust not\b|\bnever\b|\bforbid|\bavoid\b|"
            r"\bwithout\b|\bno\b).{0,80}placeholders?",
            msg=(
                "ADR-0006 S4 Success: prompt instructions must forbid placeholders "
                "(corpus placeholder text alone is not enough)"
            ),
        )
        self.assertRegex(
            instruction,
            r"(?i)(?:\bdo not\b|\bdon't\b|\bmust not\b|\bnever\b|\bforbid|\bavoid\b).{0,120}"
            r"(?:assistant chrome|assistant wrapping|letter[- ]to[- ]employer tone|"
            r"Here is your updated text|Feel free to adjust)",
            msg=(
                "ADR-0006 S4 Success: prompt instructions must forbid assistant "
                "chrome / letter-to-employer tone (sample symptoms)"
            ),
        )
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
        self.assertNotRegex(
            text,
            r"(?i)\bthank you for your consideration\b|\bbest regards\b",
            msg=(
                "ADR-0006 S4 Success: accepted text is Self-introduction shape "
                "(not a cover letter to an employer; no thanks/regards chrome)"
            ),
        )
        self.assertNotIn(
            "THANKS_MARKER",
            text,
            msg="ADR-0006 S4 Success: accepted text has no thanks chrome",
        )
        self.assertNotIn(
            "REGARDS_MARKER",
            text,
            msg="ADR-0006 S4 Success: accepted text has no regards chrome",
        )
        self.assertNotIn(
            "PLACEHOLDER_MARKER",
            text,
            msg="ADR-0006 S4 Success: accepted text has no placeholders",
        )
        self.assertNotIn(
            LETTER_PLACEHOLDER,
            text,
            msg="ADR-0006 S4 Success: accepted text has no placeholders",
        )
        for sample in (
            *_S4_ASSISTANT_LETTER_CHROME_SAMPLES,
            *_S4_MULTILINGUAL_ASSISTANT_CHROME_SAMPLES,
        ):
            self.assertNotIn(
                sample,
                text,
                msg=(
                    "ADR-0006 S4 Success: accepted text must not retain assistant/"
                    f"letter chrome sample {sample!r} (including multilingual)"
                ),
            )

    def test_adr0006_s4_failure_no_separate_job_targeted_letter_artifact(self):
        """ADR-0006 S4 Failure: only SI text+date change; sample chrome not persisted; no E_cv wipe."""
        profile = self._profile("da")
        bp = _bootstrap()
        d = date(2026, 5, 1)
        prior = f"I delivered platforms at {E_CV_EMPLOYER}."
        _write(self.portrait_path, prior)
        _write(
            self.cv_path,
            f"Senior Python engineer at {E_CV_EMPLOYER}. {PERSON_TRUTH_P} collaborates on APIs.",
        )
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

        def _generate(prompt, max_tokens=0, **_kwargs):
            return (
                f"{ASSISTANT_CHROME_UPDATED}\n"
                f"{ASSISTANT_CHROME_DA}\n"
                f"I am an engineer who collaborates widely at {E_CV_EMPLOYER}.\n"
                f"{ASSISTANT_CHROME_ADJUST}\n"
                f"{LETTER_TONE_LOOK_FORWARD}\n"
                f"I am {LETTER_TONE_WELL_SUITED}."
            )

        llm = MagicMock()
        llm.generate.side_effect = _generate
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        scrubbed_draft = result["draft"]
        self.assertNotEqual(
            scrubbed_draft.strip(),
            prior.strip(),
            msg=(
                "ADR-0006 S4 Failure: prepare must return a scrubbed Self-introduction "
                "draft distinct from the prior committed text"
            ),
        )
        bp.accept_block(SI_BLOCK, profile, scrubbed_draft)
        saved = bp.load_block_text(SI_BLOCK, profile)
        self.assertEqual(
            saved,
            scrubbed_draft,
            msg=(
                "ADR-0006 S4 Failure: accept updates Self-introduction committed text "
                "to the scrubbed draft"
            ),
        )
        self.assertNotEqual(
            saved.strip(),
            prior.strip(),
            msg=(
                "ADR-0006 S4 Failure: only the Self-introduction committed text "
                "changes among letter-like outputs (SI text became the scrubbed draft)"
            ),
        )
        after_day = bp.last_generated_day(SI_BLOCK, profile)
        self.assertIsNotNone(
            after_day,
            msg="ADR-0006 S4 Failure: accept bumps Self-introduction last-generated date",
        )
        self.assertGreater(
            after_day,
            d,
            msg=(
                "ADR-0006 S4 Failure: only the Self-introduction committed text "
                "(and its last-generated date) change among letter-like outputs"
            ),
        )
        chrome = bp.chrome_state(SI_BLOCK, profile, textarea=saved)
        copy_text = chrome["copy_text"]
        for sample in (
            *_S4_ASSISTANT_LETTER_CHROME_SAMPLES,
            ASSISTANT_CHROME_DA,
        ):
            self.assertNotIn(
                sample,
                saved,
                msg=(
                    "ADR-0006 S4 Failure: sample assistant/letter chrome must not "
                    f"be what accept persists ({sample!r})"
                ),
            )
            self.assertNotIn(
                sample,
                copy_text,
                msg=(
                    "ADR-0006 S4 Failure: sample assistant/letter chrome must not "
                    f"be what Copy persists ({sample!r})"
                ),
            )
        self.assertIn(
            E_CV_EMPLOYER,
            saved,
            msg=(
                "ADR-0006 S4 Failure: employers from CV or from the approved prior "
                "Self-introduction are not blanket-scrubbed solely by final-draft "
                "chrome cleaning"
            ),
        )
        self.assertIn(
            E_CV_EMPLOYER,
            copy_text,
            msg=(
                "ADR-0006 S4 Failure: Copy must retain employers from CV or approved "
                "prior Self-introduction (no blanket employer scrub by chrome cleaning)"
            ),
        )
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
        """ADR-0006 S7 Failure: Voice mining, Generate insufficient status-only, and day-window still as ADR-0003.

        Then (ADR-0006 S7 Failure that matters): Voice empty vs insufficient as status-only per
        ADR-0003 Decision 11 / S5–S7 (sorry never body/draft; Generate → empty body; …).
        """
        profile = self._profile("da")
        bp = _bootstrap()
        # Generate insufficient → empty body; canonical sorry in status only (ADR-0003 S5).
        committed_before = "Prior non-empty Danish voice"
        bp.save_block_text("voice:da", profile, committed_before)
        result = bp.prepare_generate("voice:da", self.db_path, profile, _mock_llm("x"))
        self.assertEqual(
            result["draft"],
            "",
            msg="ADR-0006 S7 Failure: Generate insufficient → draft/body empty (not sorry)",
        )
        self.assertNotEqual(result["draft"], VOICE_SORRY)
        self.assertNotIn(VOICE_SORRY, result["draft"])
        self.assertEqual(
            _voice_status_text(result=result).strip(),
            VOICE_SORRY,
            msg="ADR-0006 S7 Failure: status shows canonical sorry (status-only)",
        )
        self.assertEqual(
            bp.load_block_text("voice:da", profile),
            committed_before,
            msg="ADR-0006 S7 Failure: empty/sorry-as-content not persisted",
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

    def test_adr0006_s7_failure_voice_update_insufficient_keeps_base(self):
        """ADR-0006 S7 Failure: Update insufficient → keep base B; status sorry; committed B (ADR-0003 Decision 11).

        Then (ADR-0006 S7 Failure that matters): … Update → keep base … remain as still-accepted
        ADR-0003 Voice scenarios. Uniquely fails if Update-insufficient replaces draft with empty/sorry.
        """
        profile = self._profile("da")
        bp = _bootstrap()
        base_b = "Committed base voice B for ADR-0006 S7"
        d = date(2026, 3, 15)
        bp.save_block_text("voice:da", profile, base_b)
        bp.set_last_generated_day("voice:da", profile, d)
        # Date D set (Update enabled); no usable Update letters → insufficient.
        result = bp.prepare_update("voice:da", self.db_path, profile, _mock_llm("x"))
        draft = result["draft"]
        self.assertEqual(
            draft,
            base_b,
            msg="ADR-0006 S7 Failure: Update insufficient → draft remains base B",
        )
        self.assertNotEqual(draft, "")
        self.assertNotEqual(draft, VOICE_SORRY)
        self.assertNotIn(VOICE_SORRY, draft)
        self.assertEqual(
            _voice_status_text(result=result).strip(),
            VOICE_SORRY,
            msg="ADR-0006 S7 Failure: Update insufficient → status shows canonical sorry",
        )
        self.assertEqual(bp.load_block_text("voice:da", profile), base_b)
        self.assertEqual(bp.last_generated_day("voice:da", profile), d)

    def test_adr0006_s7_failure_voice_never_attempted_open_no_sorry(self):
        """ADR-0006 S7 Failure: never-attempted open → empty body; sorry neither in body nor status.

        Then (ADR-0006 S7 Failure that matters): … never-attempted → empty with sorry neither in
        body nor status … Uniquely fails if open injects sorry into display_block_text or status.
        """
        profile = self._profile("da")
        bp = _bootstrap()
        self.assertEqual(bp.load_block_text("voice:da", profile), "")
        self.assertIsNone(bp.last_generated_day("voice:da", profile))

        body = bp.display_block_text("voice:da", profile)
        self.assertEqual(
            body,
            "",
            msg="ADR-0006 S7 Failure: never-attempted open → display body empty",
        )
        self.assertNotIn(VOICE_SORRY, body)

        chrome = bp.chrome_state("voice:da", profile, textarea=body)
        self.assertNotIn(
            VOICE_SORRY,
            _voice_status_text(chrome=chrome),
            msg="ADR-0006 S7 Failure: never-attempted open → sorry not in chrome status",
        )
        html = _render_portrait_page(self.tmpdir, profile)
        page_status = _voice_card_status_from_page(html, "da")
        self.assertNotIn(
            VOICE_SORRY,
            page_status,
            msg="ADR-0006 S7 Failure: never-attempted open → sorry not in block status on page",
        )


# ---------------------------------------------------------------------------
# S8 — CV corpus from plain text or PDF
# ---------------------------------------------------------------------------

# Distinctive extractable PDF person CV (must appear as the CV corpus slice).
PDF_CV_PERSON_TEXT = (
    "Senior Python engineer PDF_CV_EXTRACT_MARKER collaborates on APIs."
)
# Plain-text CV marker (unchanged reading path).
PLAIN_CV_PERSON_TEXT = (
    "Senior Python engineer PLAIN_CV_TEXT_MARKER collaborates on APIs."
)
HAVE_USABLE_S8 = "have_usable_s8_marker"
# Would only appear if Spejder invents CV / runs OCR on empty/missing/unusable CV.
INVENTED_CV_WORDING = "INVENTED_CV_WORDING_S8_MARKER"
OCR_CV_WORDING = "OCR_CV_TEXT_S8_MARKER"
WANT_EXCLUDED_S8 = "want_excluded_s8_marker"
FEEDBACK_EXCLUDED_S8 = "FEEDBACK_EXCLUDED_S8_MARKER"
RAW_LETTER_EXCLUDED_S8 = "RAW_LETTER_BODY_EXCLUDED_S8_MARKER"
# Product-facing cue that expected PDF tooling is missing (ADR-0006 S8 Empty B /
# Failure B). Raw ImportError text alone (e.g. "No module named 'pypdf'") is not
# this cue.
_PDF_TOOLING_MISSING_CUE = re.compile(
    r"pdf\s+tooling\s+is\s+missing|"
    r"missing\s+(?:expected\s+)?pdf\s+tooling|"
    r"pdf\s+tooling\s+missing",
    re.IGNORECASE,
)


def _write_bytes(path: str, data: bytes) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(data)


def _minimal_pdf_with_text_layer(text: str) -> bytes:
    """Hand-built PDF whose extractable text layer contains ``text`` (no PDF libs)."""
    esc = (
        text.replace("\\", "\\\\")
        .replace("(", "\\(")
        .replace(")", "\\)")
    )
    stream = f"BT\n/F1 12 Tf\n72 720 Td\n({esc}) Tj\nET\n".encode("latin-1")
    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Contents 4 0 R /Resources << /Font << /F1 5 0 R >> >> >>\nendobj\n"
        ),
        (
            f"4 0 obj\n<< /Length {len(stream)} >>\nstream\n".encode("latin-1")
            + stream
            + b"endstream\nendobj\n"
        ),
        b"5 0 obj\n<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>\nendobj\n",
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("ascii")
    )
    return bytes(out)


def _minimal_pdf_no_usable_text_layer() -> bytes:
    """Hand-built PDF with an empty content stream (no text operators / no OCR)."""
    stream = b""
    objects = [
        b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n",
        b"2 0 obj\n<< /Type /Pages /Kids [3 0 R] /Count 1 >>\nendobj\n",
        (
            b"3 0 obj\n<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] "
            b"/Contents 4 0 R /Resources << >> >>\nendobj\n"
        ),
        (
            f"4 0 obj\n<< /Length {len(stream)} >>\nstream\n".encode("ascii")
            + stream
            + b"endstream\nendobj\n"
        ),
    ]
    out = bytearray(b"%PDF-1.4\n")
    offsets = [0]
    for obj in objects:
        offsets.append(len(out))
        out.extend(obj)
    xref_pos = len(out)
    out.extend(f"xref\n0 {len(objects) + 1}\n".encode("ascii"))
    out.extend(b"0000000000 65535 f \n")
    for off in offsets[1:]:
        out.extend(f"{off:010d} 00000 n \n".encode("ascii"))
    out.extend(
        (
            f"trailer\n<< /Size {len(objects) + 1} /Root 1 0 R >>\n"
            f"startxref\n{xref_pos}\n%%EOF\n"
        ).encode("ascii")
    )
    return bytes(out)


def _cv_section_from_prompt(prompt: str) -> str:
    """Return the CV TEXT corpus slice from a Self-introduction write prompt."""
    marker = "CV TEXT:"
    if marker not in prompt:
        return ""
    after = prompt.split(marker, 1)[1]
    # Next labeled section or end.
    for next_label in (
        "\nSKILLS I HAVE",
        "\nPROCESSED LETTER ACCENTS",
        "\nPRIOR COMMITTED",
        "\nSKILLS TO LEARN",
        "\nSKILLS NOT FOR ME",
    ):
        if next_label in after:
            after = after.split(next_label, 1)[0]
            break
    return after.strip()


def _missing_pdf_tooling():
    """Simulate expected PDF tooling missing without uninstalling ``pypdf``.

    Raises ``ImportError`` on the PDF extract path — the product's distinct
    failure-to-read signal for missing install-expectation tooling.
    """

    def _boom(*_args, **_kwargs):
        raise ImportError("No module named 'pypdf'")

    return patch("spejder.parsers.cv_parser._extract_pdf_text", side_effect=_boom)


def _s8_block_message(result: dict | None = None, error: str | None = None) -> str:
    """Self-introduction block user-visible message after Generate/Update."""
    parts = [
        str((result or {}).get(key) or "")
        for key in ("soft_note", "note", "status", "fit_note", "message")
    ]
    if error is not None:
        parts.append(str(error))
    return " ".join(parts).strip()


def _s8_shared_status(bp, profile) -> str:
    """Shared status chrome text for the Self-introduction block (after Copy)."""
    status_fn = getattr(bp, "progress_status", None)
    if not callable(status_fn):
        return ""
    try:
        status = status_fn(SI_BLOCK, profile) or {}
    except Exception:  # noqa: BLE001 — seam optional for assertion surface
        return ""
    if not isinstance(status, dict):
        return ""
    return " ".join(
        str(status.get(key) or "")
        for key in ("message", "status_text", "chrome_status", "shared_status", "error")
    ).strip()


def _has_pdf_tooling_missing_cue(*texts: str) -> bool:
    return bool(_PDF_TOOLING_MISSING_CUE.search(" ".join(texts)))


def _create_portrait_api_client(tmpdir: str, profile: AppConfig, db_path: str) -> TestClient:
    """Portrait TestClient with a model path so Generate/Update may run."""
    app = create_app(
        db_path=db_path,
        profile_path=os.path.join(tmpdir, "profile.json"),
        runtime_profile=profile,
        model_path="/fake/model.gguf",
        report_dir=os.path.join(tmpdir, "outbox"),
        get_title_translation_llm=lambda: None,
        persist_runtime_profile=lambda: None,
        reload_runtime_profile=lambda: None,
        queue_dashboard_rebuild=lambda reason="": None,
        cli_verbose=False,
    )
    return TestClient(app)


def _extract_js_function_body(text: str, name: str) -> str:
    pattern = re.compile(
        rf"(?:async\s+)?function\s+{re.escape(name)}\s*\([^)]*\)\s*\{{",
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        return ""
    start = match.end() - 1
    depth = 0
    for i, ch in enumerate(text[start:], start=start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
    return ""


def _js_assigns_soft_note_to_block_status(page_html: str) -> bool:
    """True when dashboard Generate/Update success path puts soft_note into `.block-status`."""
    action = _extract_js_function_body(page_html, "_bootstrapBlockAction")
    update = _extract_js_function_body(page_html, "updatePortraitStatus")
    surface = f"{action}\n{update}"
    if not re.search(r"\bsoft_note\b", surface):
        return False
    return bool(
        re.search(
            r"status\.textContent\s*=[^;]*soft_note|"
            r"soft_note[^;\n]*status\.textContent",
            surface,
            flags=re.IGNORECASE,
        )
    )


def _dashboard_block_status_after_prepare(payload: dict, page_html: str) -> str:
    """Operator-visible shared `.block-status` after dashboard Generate/Update success.

    Soft_note counts only when the dashboard JS assigns it into that status text
    (alone or combined with Review draft). Raw API JSON soft_note is not enough.
    """
    parts: list[str] = []
    if _js_assigns_soft_note_to_block_status(page_html):
        soft = str(payload.get("soft_note") or "").strip()
        if soft:
            parts.append(soft)
    if str(payload.get("draft") or "").strip():
        parts.append("Review draft — edit if needed, then Save")
    return " ".join(parts).strip()


class Adr0006S8CvPlainTextOrPdfTest(_Adr0006Case):
    def _profile_s8(self, *, have: list[str] | None = None, want: list[str] | None = None):
        profile = _profile_with_langs("da", portrait_path=self.portrait_path)
        profile.default_cv_path = self.cv_path
        profile.user_skills = list(have) if have is not None else [HAVE_USABLE_S8, "python"]
        profile.missing_skills_suggestions = (
            list(want) if want is not None else [WANT_EXCLUDED_S8]
        )
        return profile

    def _seed_excluded_want_feedback_raw(self) -> None:
        job = _insert_applied(
            self.db_path, "https://example.com/s8-excluded", company="S8ExCo"
        )
        _force_cover_letter(
            self.db_path,
            job,
            (
                f"Dear Hiring Manager,\n{RAW_LETTER_EXCLUDED_S8}\n"
                f"Email {CONTACT_C}."
            ),
        )
        fb = _insert_applied(self.db_path, "https://example.com/s8-fb", company="S8FbCo")
        set_job_interview_stopped(self.db_path, fb, True)
        set_job_company_feedback(self.db_path, fb, FEEDBACK_EXCLUDED_S8)

    def test_adr0006_s8_success_pdf_extracted_text_is_cv_corpus_slice(self):
        """ADR-0006 S8 Success (PDF): extractable PDF → CV slice is that text; no invent."""
        self.cv_path = os.path.join(self.tmpdir, "CV.pdf")
        _write_bytes(self.cv_path, _minimal_pdf_with_text_layer(PDF_CV_PERSON_TEXT))
        profile = self._profile_s8()
        bp = _bootstrap()
        self._seed_excluded_want_feedback_raw()

        # Echo CV-backed person corpus so accept can reflect it.
        draft = f"I collaborate on APIs. {PDF_CV_PERSON_TEXT}"
        llm = _mock_llm(draft)
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        cv_slice = _cv_section_from_prompt(prompt)

        self.assertIn(
            PDF_CV_PERSON_TEXT,
            cv_slice,
            msg=(
                "ADR-0006 S8 Success (PDF): write input must include extracted PDF "
                "text as the full CV corpus slice"
            ),
        )
        # Same role as plain-text CV: readable CV body, not raw PDF structure dump.
        for noise in ("%PDF", "/Type /Catalog", "endobj", "startxref"):
            self.assertNotIn(
                noise,
                cv_slice,
                msg=(
                    "ADR-0006 S8 Success (PDF): CV corpus slice must be extracted "
                    f"text, not raw PDF bytes (found {noise!r})"
                ),
            )
        self.assertNotIn(WANT_EXCLUDED_S8, prompt.lower())
        self.assertNotIn(FEEDBACK_EXCLUDED_S8, prompt)
        self.assertNotIn(RAW_LETTER_EXCLUDED_S8, prompt)
        self.assertNotIn(INVENTED_CV_WORDING, prompt)
        self.assertNotIn(INVENTED_CV_WORDING, result["draft"])

        bp.accept_block(SI_BLOCK, profile, result["draft"])
        saved = bp.load_block_text(SI_BLOCK, profile)
        self.assertEqual(saved, result["draft"])
        self.assertIn(
            "PDF_CV_EXTRACT_MARKER",
            saved,
            msg=(
                "ADR-0006 S8 Success (PDF): after accept, committed Self-introduction "
                "reflects that CV-backed person corpus"
            ),
        )
        self.assertNotIn(INVENTED_CV_WORDING, saved)

    def test_adr0006_s8_success_plain_text_cv_reading_unchanged(self):
        """ADR-0006 S8 Success (plain text): plain-text CV is the CV slice; reading unchanged."""
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        _write(self.cv_path, PLAIN_CV_PERSON_TEXT)
        profile = self._profile_s8()
        bp = _bootstrap()
        self._seed_excluded_want_feedback_raw()

        draft = f"I collaborate on APIs. {PLAIN_CV_PERSON_TEXT}"
        llm = _mock_llm(draft)
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        prompt = self._prompt(llm)
        cv_slice = _cv_section_from_prompt(prompt)

        self.assertEqual(
            cv_slice,
            PLAIN_CV_PERSON_TEXT,
            msg=(
                "ADR-0006 S8 Success (plain text): write input must include that "
                "plain-text CV as the full CV corpus slice"
            ),
        )
        self.assertNotIn(WANT_EXCLUDED_S8, prompt.lower())
        self.assertNotIn(FEEDBACK_EXCLUDED_S8, prompt)
        self.assertNotIn(RAW_LETTER_EXCLUDED_S8, prompt)

        bp.accept_block(SI_BLOCK, profile, result["draft"])
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), result["draft"])
        self.assertIn("PLAIN_CV_TEXT_MARKER", bp.load_block_text(SI_BLOCK, profile))

    def _point_cv_at_unusable(self, kind: str) -> None:
        """Point profile CV location at an empty/missing/unusable CV of ``kind``."""
        if kind == "empty_pdf":
            self.cv_path = os.path.join(self.tmpdir, "CV_scanned.pdf")
            _write_bytes(self.cv_path, _minimal_pdf_no_usable_text_layer())
        elif kind == "empty_txt":
            self.cv_path = os.path.join(self.tmpdir, "CV_empty.txt")
            _write(self.cv_path, "")
        elif kind == "missing_path":
            self.cv_path = os.path.join(self.tmpdir, "missing", "no_such_cv.txt")
            # Do not create the path — missing file is the unusable kind.
        else:
            raise AssertionError(f"ADR-0006 S8: unknown unusable CV kind {kind!r}")

    def test_adr0006_s8_empty_a_unusable_cv_continues_with_have(self):
        """ADR-0006 S8 Empty A: any empty/missing/unusable CV + Have → omit CV; continue; may save."""
        # Same Then for empty PDF / empty plain text / missing path (shared row).
        bp = _bootstrap()
        usable_draft = f"I work with {HAVE_USABLE_S8} and collaborate broadly."
        for kind in ("empty_pdf", "empty_txt", "missing_path"):
            with self.subTest(kind=kind):
                # Distinct blocks dir per kind (meta/date keyed by portrait directory).
                kind_dir = os.path.join(self.tmpdir, f"s8_empty_a_{kind}")
                os.makedirs(kind_dir, exist_ok=True)
                self.portrait_path = os.path.join(kind_dir, "portrait.txt")
                self._point_cv_at_unusable(kind)
                profile = self._profile_s8(have=[HAVE_USABLE_S8, "python"])

                # Absent committed + absent date
                self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
                self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))
                llm = _mock_llm(usable_draft)
                try:
                    result_absent = bp.prepare_generate(
                        SI_BLOCK, self.db_path, profile, llm
                    )
                except Exception as exc:  # noqa: BLE001 — Then: continues, not refuse
                    self.fail(
                        "ADR-0006 S8 Empty A: Generate must continue with usable Have "
                        f"when CV is empty/missing/unusable ({kind}) (got {exc!r})"
                    )
                prompt_absent = self._prompt(llm)
                cv_slice_absent = _cv_section_from_prompt(prompt_absent)
                self.assertFalse(
                    cv_slice_absent.strip(),
                    msg=(
                        "ADR-0006 S8 Empty A: CV slice must be omitted/empty for "
                        f"empty/missing/unusable CV ({kind})"
                    ),
                )
                self.assertIn(
                    HAVE_USABLE_S8,
                    prompt_absent,
                    msg=(
                        "ADR-0006 S8 Empty A: Generate continues with Have in the "
                        f"write input ({kind})"
                    ),
                )
                self.assertNotIn(INVENTED_CV_WORDING, prompt_absent)
                self.assertNotIn(OCR_CV_WORDING, prompt_absent)
                self.assertNotIn(INVENTED_CV_WORDING, result_absent["draft"])
                self.assertNotIn(OCR_CV_WORDING, result_absent["draft"])
                # Soft note that CV was skipped is allowed for PDF skip and is not
                # required for plain text (or missing path) — continue must succeed
                # without requiring a soft note.
                soft_note_absent = " ".join(
                    str(result_absent.get(key) or "")
                    for key in ("soft_note", "note", "status", "fit_note", "message")
                )
                del soft_note_absent
                bp.accept_block(SI_BLOCK, profile, result_absent["draft"])
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile),
                    result_absent["draft"],
                    msg=(
                        "ADR-0006 S8 Empty A: accept-ready draft may be saved "
                        f"({kind})"
                    ),
                )
                self.assertNotIn(
                    INVENTED_CV_WORDING, bp.load_block_text(SI_BLOCK, profile)
                )
                self.assertNotIn(OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile))

                # Present committed + date D — Update continues with prior + Have.
                d = date(2026, 5, 10)
                prior = f"Prior committed self-introduction S8 {kind}"
                _write(self.portrait_path, prior)
                bp.set_last_generated_day(SI_BLOCK, profile, d)
                llm_update = _mock_llm(f"{prior} plus Have update.")
                try:
                    result_present = bp.prepare_update(
                        SI_BLOCK, self.db_path, profile, llm_update
                    )
                except Exception as exc:  # noqa: BLE001
                    self.fail(
                        "ADR-0006 S8 Empty A: Update must continue with prior + Have "
                        f"when CV is empty/missing/unusable ({kind}) (got {exc!r})"
                    )
                prompt_present = self._prompt(llm_update)
                self.assertFalse(
                    _cv_section_from_prompt(prompt_present).strip(),
                    msg=(
                        "ADR-0006 S8 Empty A: Update CV slice omitted/empty "
                        f"({kind})"
                    ),
                )
                self.assertIn(prior, prompt_present)
                self.assertIn(HAVE_USABLE_S8, prompt_present)
                self.assertNotIn(INVENTED_CV_WORDING, prompt_present)
                self.assertNotIn(OCR_CV_WORDING, prompt_present)
                bp.accept_block(SI_BLOCK, profile, result_present["draft"])
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile),
                    result_present["draft"],
                    msg=(
                        "ADR-0006 S8 Empty A: accept-ready Update draft may be saved "
                        f"({kind})"
                    ),
                )
                # Soft note allowed for PDF skip; not required for plain text.
                soft_note = " ".join(
                    str(result_present.get(key) or "")
                    for key in ("soft_note", "note", "status", "fit_note", "message")
                )
                del soft_note

    def test_adr0006_s8_empty_b_existing_pdf_tooling_missing_continues_with_cue(self):
        """ADR-0006 S8 Empty B: existing PDF + tooling missing + Have → omit CV; continue; cue."""
        bp = _bootstrap()
        usable_draft = f"I work with {HAVE_USABLE_S8} after PDF tooling gap."
        self.cv_path = os.path.join(self.tmpdir, "existing_tooling_gap.pdf")
        _write_bytes(self.cv_path, _minimal_pdf_with_text_layer(PDF_CV_PERSON_TEXT))
        self.assertTrue(
            os.path.isfile(self.cv_path),
            msg="ADR-0006 S8 Empty B: fixture must be an existing PDF file",
        )
        profile = self._profile_s8(have=[HAVE_USABLE_S8, "python"])
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile))

        llm = _mock_llm(usable_draft)
        with _missing_pdf_tooling():
            try:
                result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
            except Exception as exc:  # noqa: BLE001 — Then: continue, not refuse
                self.fail(
                    "ADR-0006 S8 Empty B: Generate must continue with usable Have "
                    f"when expected PDF tooling is missing for an existing PDF "
                    f"(got {exc!r})"
                )

        prompt = self._prompt(llm)
        self.assertFalse(
            _cv_section_from_prompt(prompt).strip(),
            msg="ADR-0006 S8 Empty B: CV must be omitted when PDF tooling is missing",
        )
        self.assertIn(
            HAVE_USABLE_S8,
            prompt,
            msg="ADR-0006 S8 Empty B: continue with Have in the write input",
        )
        self.assertNotIn(INVENTED_CV_WORDING, prompt)
        self.assertNotIn(OCR_CV_WORDING, prompt)
        self.assertNotIn(PDF_CV_PERSON_TEXT, prompt)
        self.assertNotIn(INVENTED_CV_WORDING, result["draft"])
        self.assertNotIn(OCR_CV_WORDING, result["draft"])

        block_msg = _s8_block_message(result)
        shared = _s8_shared_status(bp, profile)
        self.assertTrue(
            _has_pdf_tooling_missing_cue(block_msg)
            or _has_pdf_tooling_missing_cue(shared),
            msg=(
                "ADR-0006 S8 Empty B: after Generate returns, block message or "
                "shared status must contain that PDF tooling is missing "
                f"(block_msg={block_msg!r}, shared={shared!r})"
            ),
        )

        # Accept not required for the cue; draft may still be saved.
        bp.accept_block(SI_BLOCK, profile, result["draft"])
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            result["draft"],
            msg="ADR-0006 S8 Empty B: accept-ready draft may still be saved",
        )
        self.assertNotIn(INVENTED_CV_WORDING, bp.load_block_text(SI_BLOCK, profile))
        self.assertNotIn(OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile))

        # Update path: prior + Have; cue still required after return.
        d = date(2026, 5, 10)
        prior = "Prior committed self-introduction S8 Empty B"
        _write(self.portrait_path, prior)
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        llm_update = _mock_llm(f"{prior} plus Have after tooling gap.")
        with _missing_pdf_tooling():
            try:
                result_update = bp.prepare_update(
                    SI_BLOCK, self.db_path, profile, llm_update
                )
            except Exception as exc:  # noqa: BLE001
                self.fail(
                    "ADR-0006 S8 Empty B: Update must continue with prior + Have "
                    f"when PDF tooling is missing (got {exc!r})"
                )
        prompt_update = self._prompt(llm_update)
        self.assertFalse(_cv_section_from_prompt(prompt_update).strip())
        self.assertIn(prior, prompt_update)
        self.assertIn(HAVE_USABLE_S8, prompt_update)
        self.assertNotIn(INVENTED_CV_WORDING, prompt_update)
        self.assertNotIn(OCR_CV_WORDING, prompt_update)
        block_msg_u = _s8_block_message(result_update)
        shared_u = _s8_shared_status(bp, profile)
        self.assertTrue(
            _has_pdf_tooling_missing_cue(block_msg_u)
            or _has_pdf_tooling_missing_cue(shared_u),
            msg=(
                "ADR-0006 S8 Empty B: after Update returns, block message or "
                "shared status must contain that PDF tooling is missing "
                f"(block_msg={block_msg_u!r}, shared={shared_u!r})"
            ),
        )
        bp.accept_block(SI_BLOCK, profile, result_update["draft"])
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile),
            result_update["draft"],
            msg="ADR-0006 S8 Empty B: accept-ready Update draft may still be saved",
        )

    def test_adr0006_s8_empty_b_portrait_api_operator_sees_soft_note_in_status(
        self,
    ):
        """ADR-0006 S8 Empty B: after Generate/Update, shared `.block-status` shows PDF tooling cue.

        Operator surface is dashboard shared `.block-status`: JS must assign soft_note
        into that text (alone or with Review draft). Raw API JSON soft_note alone
        must not satisfy the Then. Failure-path errors are out of scope here.
        """
        bp = _bootstrap()
        usable_draft = f"I work with {HAVE_USABLE_S8} after PDF tooling gap via API."
        self.cv_path = os.path.join(self.tmpdir, "existing_tooling_gap_api.pdf")
        _write_bytes(self.cv_path, _minimal_pdf_with_text_layer(PDF_CV_PERSON_TEXT))
        self.assertTrue(
            os.path.isfile(self.cv_path),
            msg="ADR-0006 S8 Empty B: fixture must be an existing PDF file",
        )
        profile = self._profile_s8(have=[HAVE_USABLE_S8, "python"])
        client = _create_portrait_api_client(self.tmpdir, profile, self.db_path)
        page_html = _render_portrait_page(self.tmpdir, profile)

        with (
            _missing_pdf_tooling(),
            patch("spejder.server.routers.portrait.LocalLLM") as mock_llm_cls,
        ):
            mock_llm_cls.return_value.generate.return_value = usable_draft
            response = client.post(
                "/api/portrait/generate",
                json={"block_id": SI_BLOCK},
            )
        self.assertEqual(
            response.status_code,
            200,
            msg=(
                "ADR-0006 S8 Empty B: Portrait Generate must continue with Have "
                f"when PDF tooling is missing (status={response.status_code}, "
                f"body={response.text!r})"
            ),
        )
        payload = response.json()
        self.assertTrue(payload.get("ok"), msg=f"payload={payload!r}")
        self.assertTrue(
            str(payload.get("draft") or "").strip(),
            msg="ADR-0006 S8 Empty B: accept-ready draft may still be saved",
        )
        self.assertNotIn(INVENTED_CV_WORDING, str(payload.get("draft") or ""))
        self.assertNotIn(OCR_CV_WORDING, str(payload.get("draft") or ""))

        block_status = _dashboard_block_status_after_prepare(payload, page_html)
        self.assertTrue(
            _has_pdf_tooling_missing_cue(block_status),
            msg=(
                "ADR-0006 S8 Empty B: after Generate returns via the dashboard "
                "path, shared .block-status must contain that PDF tooling is "
                "missing (soft_note alone on the API JSON is not enough; JS must "
                "put soft_note into .block-status, alone or with Review draft) "
                f"(block_status={block_status!r}, "
                f"api_soft_note={payload.get('soft_note')!r}, "
                f"js_assigns_soft_note="
                f"{_js_assigns_soft_note_to_block_status(page_html)})"
            ),
        )

        # Update path: prior + Have; same .block-status Then after return.
        d = date(2026, 5, 10)
        prior = "Prior committed self-introduction S8 Empty B API"
        _write(self.portrait_path, prior)
        bp.set_last_generated_day(SI_BLOCK, profile, d)
        update_draft = f"{prior} plus Have after tooling gap via API."
        with (
            _missing_pdf_tooling(),
            patch("spejder.server.routers.portrait.LocalLLM") as mock_llm_cls,
        ):
            mock_llm_cls.return_value.generate.return_value = update_draft
            response_u = client.post(
                "/api/portrait/update",
                json={"block_id": SI_BLOCK},
            )
        self.assertEqual(
            response_u.status_code,
            200,
            msg=(
                "ADR-0006 S8 Empty B: Portrait Update must continue with prior + Have "
                f"when PDF tooling is missing (status={response_u.status_code}, "
                f"body={response_u.text!r})"
            ),
        )
        payload_u = response_u.json()
        self.assertTrue(payload_u.get("ok"), msg=f"payload={payload_u!r}")
        block_status_u = _dashboard_block_status_after_prepare(payload_u, page_html)
        self.assertTrue(
            _has_pdf_tooling_missing_cue(block_status_u),
            msg=(
                "ADR-0006 S8 Empty B: after Update returns via the dashboard "
                "path, shared .block-status must contain that PDF tooling is "
                "missing (soft_note alone on the API JSON is not enough; JS must "
                "put soft_note into .block-status, alone or with Review draft) "
                f"(block_status={block_status_u!r}, "
                f"api_soft_note={payload_u.get('soft_note')!r}, "
                f"js_assigns_soft_note="
                f"{_js_assigns_soft_note_to_block_status(page_html)})"
            ),
        )

    def test_adr0006_s8_conflict_have_absent_pdf_path_tooling_missing_no_cue(self):
        """ADR-0006 S8 Conflict (Have): absent-.pdf path + tooling missing + Have → continue; no cue."""
        bp = _bootstrap()
        usable_draft = f"I work with {HAVE_USABLE_S8} without a PDF path."
        for kind in ("absent_path", "non_file"):
            with self.subTest(kind=kind):
                kind_dir = os.path.join(self.tmpdir, f"s8_conflict_have_{kind}")
                os.makedirs(kind_dir, exist_ok=True)
                self.portrait_path = os.path.join(kind_dir, "portrait.txt")
                if kind == "absent_path":
                    self.cv_path = os.path.join(
                        kind_dir, "missing", "no_such_cv.pdf"
                    )
                    self.assertFalse(os.path.exists(self.cv_path))
                else:
                    # Non-file whose path string looks like a PDF.
                    self.cv_path = os.path.join(kind_dir, "directory_not_file.pdf")
                    os.makedirs(self.cv_path, exist_ok=True)
                    self.assertTrue(os.path.isdir(self.cv_path))
                    self.assertFalse(os.path.isfile(self.cv_path))

                profile = self._profile_s8(have=[HAVE_USABLE_S8, "python"])
                llm = _mock_llm(usable_draft)
                with _missing_pdf_tooling():
                    try:
                        result = bp.prepare_generate(
                            SI_BLOCK, self.db_path, profile, llm
                        )
                    except Exception as exc:  # noqa: BLE001
                        self.fail(
                            "ADR-0006 S8 Conflict (Have): Generate must continue "
                            f"with usable Have for absent/non-file .pdf path "
                            f"({kind}) (got {exc!r})"
                        )
                prompt = self._prompt(llm)
                self.assertFalse(
                    _cv_section_from_prompt(prompt).strip(),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): CV omitted for absent/non-file "
                        f".pdf path ({kind})"
                    ),
                )
                self.assertIn(HAVE_USABLE_S8, prompt)
                self.assertNotIn(INVENTED_CV_WORDING, prompt)
                self.assertNotIn(OCR_CV_WORDING, prompt)
                self.assertNotIn(INVENTED_CV_WORDING, result["draft"])
                self.assertNotIn(OCR_CV_WORDING, result["draft"])

                block_msg = _s8_block_message(result)
                shared = _s8_shared_status(bp, profile)
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(block_msg),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): block message must not contain "
                        f"that PDF tooling is missing ({kind}) "
                        f"(block_msg={block_msg!r})"
                    ),
                )
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(shared),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): shared status must not contain "
                        f"that PDF tooling is missing ({kind}) "
                        f"(shared={shared!r})"
                    ),
                )
                bp.accept_block(SI_BLOCK, profile, result["draft"])
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile),
                    result["draft"],
                    msg=(
                        "ADR-0006 S8 Conflict (Have): accept-ready draft may be saved "
                        f"({kind})"
                    ),
                )
                self.assertNotIn(
                    INVENTED_CV_WORDING, bp.load_block_text(SI_BLOCK, profile)
                )
                self.assertNotIn(OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile))

                # Update under the same Given: prior + Have; no tooling-missing cue.
                d = date(2026, 5, 10)
                prior = f"Prior committed self-introduction S8 Conflict Have {kind}"
                _write(self.portrait_path, prior)
                bp.set_last_generated_day(SI_BLOCK, profile, d)
                llm_update = _mock_llm(f"{prior} plus Have without PDF path.")
                with _missing_pdf_tooling():
                    try:
                        result_update = bp.prepare_update(
                            SI_BLOCK, self.db_path, profile, llm_update
                        )
                    except Exception as exc:  # noqa: BLE001
                        self.fail(
                            "ADR-0006 S8 Conflict (Have): Update must continue with "
                            f"prior + Have for absent/non-file .pdf path ({kind}) "
                            f"(got {exc!r})"
                        )
                prompt_update = self._prompt(llm_update)
                self.assertFalse(
                    _cv_section_from_prompt(prompt_update).strip(),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): Update CV omitted for "
                        f"absent/non-file .pdf path ({kind})"
                    ),
                )
                self.assertIn(prior, prompt_update)
                self.assertIn(HAVE_USABLE_S8, prompt_update)
                self.assertNotIn(INVENTED_CV_WORDING, prompt_update)
                self.assertNotIn(OCR_CV_WORDING, prompt_update)
                self.assertNotIn(INVENTED_CV_WORDING, result_update["draft"])
                self.assertNotIn(OCR_CV_WORDING, result_update["draft"])

                block_msg_u = _s8_block_message(result_update)
                shared_u = _s8_shared_status(bp, profile)
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(block_msg_u),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): after Update returns, block "
                        "message must not contain that PDF tooling is missing "
                        f"({kind}) (block_msg={block_msg_u!r})"
                    ),
                )
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(shared_u),
                    msg=(
                        "ADR-0006 S8 Conflict (Have): after Update returns, shared "
                        "status must not contain that PDF tooling is missing "
                        f"({kind}) (shared={shared_u!r})"
                    ),
                )
                bp.accept_block(SI_BLOCK, profile, result_update["draft"])
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile),
                    result_update["draft"],
                    msg=(
                        "ADR-0006 S8 Conflict (Have): accept-ready Update draft may "
                        f"be saved ({kind})"
                    ),
                )

    def test_adr0006_s8_conflict_no_have_absent_pdf_path_tooling_missing_no_cue(self):
        """ADR-0006 S8 Conflict (no Have): absent-.pdf path + tooling missing + no Have → refuse; no cue."""
        bp = _bootstrap()
        for kind in ("absent_path", "non_file"):
            with self.subTest(kind=kind):
                kind_dir = os.path.join(self.tmpdir, f"s8_conflict_nohave_{kind}")
                os.makedirs(kind_dir, exist_ok=True)
                self.portrait_path = os.path.join(kind_dir, "portrait.txt")
                if kind == "absent_path":
                    self.cv_path = os.path.join(
                        kind_dir, "missing", "no_such_cv.pdf"
                    )
                    self.assertFalse(os.path.exists(self.cv_path))
                else:
                    self.cv_path = os.path.join(kind_dir, "directory_not_file.pdf")
                    os.makedirs(self.cv_path, exist_ok=True)
                    self.assertTrue(os.path.isdir(self.cv_path))
                    self.assertFalse(os.path.isfile(self.cv_path))

                profile_absent = self._profile_s8(have=[])
                self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
                self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
                llm = _mock_llm("Should not persist")
                with _missing_pdf_tooling():
                    with self.assertRaises(Exception) as ctx_absent:
                        bp.prepare_generate(
                            SI_BLOCK, self.db_path, profile_absent, llm
                        )
                self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
                self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
                err_absent = str(ctx_absent.exception)
                self.assertTrue(
                    err_absent.strip(),
                    msg=(
                        "ADR-0006 S8 Conflict (no Have): clear block error must be "
                        f"shown ({kind})"
                    ),
                )
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(err_absent),
                    msg=(
                        "ADR-0006 S8 Conflict (no Have): block error must not contain "
                        f"that PDF tooling is missing ({kind}) "
                        f"(err={err_absent!r})"
                    ),
                )
                self.assertNotIn(INVENTED_CV_WORDING, err_absent)
                self.assertNotIn(OCR_CV_WORDING, err_absent)

                d = date(2026, 5, 10)
                profile_present = self._profile_s8(have=["", "  "])
                committed = f"Committed SI before conflict-no-Have refuse {kind}"
                _write(self.portrait_path, committed)
                bp.set_last_generated_day(SI_BLOCK, profile_present, d)
                llm_update = _mock_llm("Should not persist on update")
                with _missing_pdf_tooling():
                    with self.assertRaises(Exception) as ctx_present:
                        bp.prepare_update(
                            SI_BLOCK, self.db_path, profile_present, llm_update
                        )
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile_present),
                    committed,
                    msg=(
                        "ADR-0006 S8 Conflict (no Have): committed Self-introduction "
                        f"text unchanged on refuse ({kind})"
                    ),
                )
                self.assertEqual(
                    bp.last_generated_day(SI_BLOCK, profile_present),
                    d,
                    msg=(
                        "ADR-0006 S8 Conflict (no Have): last-generated date "
                        f"unchanged on refuse ({kind})"
                    ),
                )
                err_present = str(ctx_present.exception)
                self.assertTrue(err_present.strip())
                self.assertFalse(
                    _has_pdf_tooling_missing_cue(err_present),
                    msg=(
                        "ADR-0006 S8 Conflict (no Have): block error must not contain "
                        f"that PDF tooling is missing ({kind}) "
                        f"(err={err_present!r})"
                    ),
                )
                self.assertNotIn(INVENTED_CV_WORDING, err_present)
                self.assertNotIn(OCR_CV_WORDING, err_present)

    def test_adr0006_s8_failure_a_unusable_cv_no_have_refuses(self):
        """ADR-0006 S8 Failure A: any empty/missing/unusable CV + no Have → refuse; text/date unchanged."""
        # Same Then for empty PDF / empty plain text / missing path (shared row).
        bp = _bootstrap()
        for kind in ("empty_pdf", "empty_txt", "missing_path"):
            with self.subTest(kind=kind):
                kind_dir = os.path.join(self.tmpdir, f"s8_fail_a_{kind}")
                os.makedirs(kind_dir, exist_ok=True)
                self.portrait_path = os.path.join(kind_dir, "portrait.txt")
                self._point_cv_at_unusable(kind)

                # Absent committed + absent date
                profile_absent = self._profile_s8(have=[])
                self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
                self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
                llm = _mock_llm("Should not persist")
                with self.assertRaises(Exception) as ctx_absent:
                    bp.prepare_generate(SI_BLOCK, self.db_path, profile_absent, llm)
                self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
                self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
                err_absent = str(ctx_absent.exception)
                self.assertTrue(
                    err_absent.strip(),
                    msg=(
                        "ADR-0006 S8 Failure A: clear block error must be shown "
                        f"({kind})"
                    ),
                )
                self.assertNotIn(INVENTED_CV_WORDING, err_absent)
                self.assertNotIn(OCR_CV_WORDING, err_absent)
                self.assertNotEqual(
                    bp.load_block_text(SI_BLOCK, profile_absent), INVENTED_CV_WORDING
                )
                self.assertNotIn(
                    OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile_absent)
                )

                # Present committed + date D
                d = date(2026, 5, 10)
                profile_present = self._profile_s8(have=["", "  "])  # no usable Have
                committed = f"Committed SI before unusable-CV refuse {kind}"
                _write(self.portrait_path, committed)
                bp.set_last_generated_day(SI_BLOCK, profile_present, d)
                llm_update = _mock_llm("Should not persist on update")
                with self.assertRaises(Exception) as ctx_present:
                    bp.prepare_update(
                        SI_BLOCK, self.db_path, profile_present, llm_update
                    )
                self.assertEqual(
                    bp.load_block_text(SI_BLOCK, profile_present),
                    committed,
                    msg=(
                        "ADR-0006 S8 Failure A: committed Self-introduction text "
                        f"unchanged on refuse ({kind})"
                    ),
                )
                self.assertEqual(
                    bp.last_generated_day(SI_BLOCK, profile_present),
                    d,
                    msg=(
                        "ADR-0006 S8 Failure A: last-generated date unchanged on "
                        f"refuse ({kind})"
                    ),
                )
                err_present = str(ctx_present.exception)
                self.assertTrue(
                    err_present.strip(),
                    msg=(
                        "ADR-0006 S8 Failure A: clear block error must be shown "
                        f"({kind})"
                    ),
                )
                self.assertNotIn(INVENTED_CV_WORDING, err_present)
                self.assertNotIn(OCR_CV_WORDING, err_present)
                self.assertNotIn(
                    INVENTED_CV_WORDING,
                    bp.load_block_text(SI_BLOCK, profile_present),
                )
                self.assertNotIn(
                    OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile_present)
                )

    def test_adr0006_s8_failure_b_existing_pdf_tooling_missing_no_have_refuses(self):
        """ADR-0006 S8 Failure B: existing PDF + tooling missing + no Have → refuse with cue."""
        bp = _bootstrap()
        self.cv_path = os.path.join(self.tmpdir, "existing_tooling_gap_fail.pdf")
        _write_bytes(self.cv_path, _minimal_pdf_with_text_layer(PDF_CV_PERSON_TEXT))
        self.assertTrue(
            os.path.isfile(self.cv_path),
            msg="ADR-0006 S8 Failure B: fixture must be an existing PDF file",
        )

        # Absent committed + absent date
        profile_absent = self._profile_s8(have=[])
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
        llm = _mock_llm("Should not persist")
        with _missing_pdf_tooling():
            with self.assertRaises(Exception) as ctx_absent:
                bp.prepare_generate(SI_BLOCK, self.db_path, profile_absent, llm)
        self.assertEqual(bp.load_block_text(SI_BLOCK, profile_absent), "")
        self.assertIsNone(bp.last_generated_day(SI_BLOCK, profile_absent))
        err_absent = str(ctx_absent.exception)
        self.assertTrue(
            err_absent.strip(),
            msg="ADR-0006 S8 Failure B: clear block error must be shown",
        )
        self.assertTrue(
            _has_pdf_tooling_missing_cue(err_absent),
            msg=(
                "ADR-0006 S8 Failure B: block error text must contain that PDF "
                f"tooling is missing (err={err_absent!r})"
            ),
        )
        self.assertNotIn(INVENTED_CV_WORDING, err_absent)
        self.assertNotIn(OCR_CV_WORDING, err_absent)
        self.assertNotEqual(
            bp.load_block_text(SI_BLOCK, profile_absent), INVENTED_CV_WORDING
        )
        self.assertNotIn(OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile_absent))

        # Present committed + date D
        d = date(2026, 5, 10)
        profile_present = self._profile_s8(have=["", "  "])
        committed = "Committed SI before PDF-tooling-missing refuse"
        _write(self.portrait_path, committed)
        bp.set_last_generated_day(SI_BLOCK, profile_present, d)
        llm_update = _mock_llm("Should not persist on update")
        with _missing_pdf_tooling():
            with self.assertRaises(Exception) as ctx_present:
                bp.prepare_update(
                    SI_BLOCK, self.db_path, profile_present, llm_update
                )
        self.assertEqual(
            bp.load_block_text(SI_BLOCK, profile_present),
            committed,
            msg=(
                "ADR-0006 S8 Failure B: committed Self-introduction text unchanged "
                "on refuse"
            ),
        )
        self.assertEqual(
            bp.last_generated_day(SI_BLOCK, profile_present),
            d,
            msg="ADR-0006 S8 Failure B: last-generated date unchanged on refuse",
        )
        err_present = str(ctx_present.exception)
        self.assertTrue(err_present.strip())
        self.assertTrue(
            _has_pdf_tooling_missing_cue(err_present),
            msg=(
                "ADR-0006 S8 Failure B: block error text must contain that PDF "
                f"tooling is missing (err={err_present!r})"
            ),
        )
        self.assertNotIn(INVENTED_CV_WORDING, err_present)
        self.assertNotIn(OCR_CV_WORDING, err_present)
        self.assertNotIn(
            INVENTED_CV_WORDING, bp.load_block_text(SI_BLOCK, profile_present)
        )
        self.assertNotIn(OCR_CV_WORDING, bp.load_block_text(SI_BLOCK, profile_present))


if __name__ == "__main__":
    unittest.main()
