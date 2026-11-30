"""ADR-0010 use-case tests: bootstrap Generate/Update live progress phases and soft ETA.

Integration / scenario tests only. Production seams via
`spejder.workflows.bootstrap_blocks` (progress-status), Portrait chrome, and the
polled progress-status API family. Missing seams fail as AssertionError.
"""

from __future__ import annotations

import importlib
import os
import re
import tempfile
import threading
import unittest
from datetime import date
from typing import Any, Mapping
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.db import ensure_db, set_job_applied, upsert_job
from spejder.db.connection import _connect
from spejder.managers.dashboard_manager import _render_html_dashboard
from spejder.server import create_app

SI_BLOCK = "portrait"
BUTTON_ORDER = ("Generate", "Update", "Save", "Copy")

# ADR-0010 S2 Self-introduction prepare phases (product language).
SI_PHASE_TRANSLATING = "translating letters"
SI_PHASE_MERGING = "merging meta-cover"
SI_PHASE_SCRUBBING = "scrubbing"
SI_PHASE_FITTING = "fitting context"
SI_PHASE_CALLING = "calling model"
SI_PHASE_REVIEWING = "reviewing draft"
SI_NAMED_PHASES = (
    SI_PHASE_TRANSLATING,
    SI_PHASE_MERGING,
    SI_PHASE_SCRUBBING,
    SI_PHASE_FITTING,
    SI_PHASE_CALLING,
    SI_PHASE_REVIEWING,
)

OPAQUE_BUSY_ONLY = re.compile(
    r"^\s*(generating|busy|in progress|working|please wait)[.…]*\s*$",
    re.I,
)
UNKNOWN_TIME_CUE = re.compile(
    r"unknown(?:\s+time)?|no\s*eta|eta\s*unavailable|time\s*unknown|n/?a\s*eta",
    re.I,
)
SECOND_PRECISION = re.compile(
    r"\b\d+\s*s(?:ec(?:ond)?s?)?\b|\b\d+:\d{2}\b",
    re.I,
)
# Whole minutes or coarser (hours); not second-precision.
SOFT_ETA_MINUTES = re.compile(
    r"less than a minute"
    r"|\b\d+\s+minutes?\b"
    r"|\b\d+\s+hours?(?:\s+\d+\s+minutes?)?\b",
    re.I,
)


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0010: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _require(bp, name: str):
    obj = getattr(bp, name, None)
    if obj is None:
        raise AssertionError(f"ADR-0010: bootstrap_blocks.{name} is required")
    return obj


def _profile_with_langs(*langs: str, portrait_path: str = "", cv_path: str = "") -> AppConfig:
    kwargs: dict = {
        "user_skills": ["python"],
        "missing_skills_suggestions": ["docker"],
        "default_cv_path": cv_path or "",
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


def _write(path: str, text: str) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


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


def _portrait_panel(html: str) -> str:
    return html[html.index('id="panel-portrait"') :]


def _card_articles(panel: str) -> list[tuple[str, str]]:
    pattern = re.compile(
        r'<article\b[^>]*\bclass="[^"]*\bportrait-card\b[^"]*"[^>]*>(.*?)</article>',
        re.I | re.DOTALL,
    )
    cards: list[tuple[str, str]] = []
    for match in pattern.finditer(panel):
        article = match.group(0)
        block = re.search(r'data-block=["\']([^"\']+)["\']', article, flags=re.I)
        if not block:
            raise AssertionError("ADR-0010: portrait-card missing data-block")
        cards.append((block.group(1), article))
    return cards


def _toolbar_html(article: str) -> str:
    match = re.search(
        r'<div\b[^>]*\bclass="[^"]*\bportrait-toolbar\b[^"]*"[^>]*>(.*?)</div>',
        article,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0010: portrait-toolbar missing on card")
    return match.group(1)


def _toolbar_button_labels(toolbar: str) -> list[str]:
    return re.findall(
        r"<button\b[^>]*>\s*(Generate|Update|Save|Copy)\s*</button>",
        toolbar,
        flags=re.I,
    )


def _elements_between_four_buttons(toolbar: str) -> list[str]:
    buttons = list(
        re.finditer(
            r"<button\b[^>]*>\s*(?:Generate|Update|Save|Copy)\s*</button>",
            toolbar,
            flags=re.I,
        )
    )
    if len(buttons) < 4:
        return ["__missing_buttons__"]
    between: list[str] = []
    for left, right in zip(buttons[:3], buttons[1:4]):
        chunk = toolbar[left.end() : right.start()].strip()
        if chunk:
            between.append(chunk)
    return between


def _assert_ltr_generate_update_save_copy(test: unittest.TestCase, toolbar: str, msg: str) -> None:
    labels = _toolbar_button_labels(toolbar)
    test.assertEqual(
        [lab.lower() for lab in labels],
        [name.lower() for name in BUTTON_ORDER],
        msg=msg,
    )
    test.assertEqual(
        _elements_between_four_buttons(toolbar),
        [],
        msg=f"{msg}: no status text between Generate, Update, Save, Copy",
    )


def _status_element_after_copy(toolbar: str) -> str:
    copy = re.search(
        r"<button\b[^>]*>\s*Copy\s*</button>",
        toolbar,
        flags=re.I,
    )
    if not copy:
        raise AssertionError("ADR-0010: Copy button missing in toolbar")
    after = toolbar[copy.end() :]
    match = re.search(
        r'<span\b[^>]*\bclass="[^"]*\b(?:portrait-status|block-status)\b[^"]*"[^>]*>.*?</span>',
        after,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0010: shared status area missing after Copy")
    return match.group(0)


def _extract_js_function_body(text: str, name: str) -> str:
    pattern = re.compile(
        rf"(?:async\s+)?function\s+{re.escape(name)}\s*\([^)]*\)\s*\{{",
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        raise AssertionError(f"ADR-0010: function {name!r} not found in dashboard HTML")
    start = match.end() - 1
    depth = 0
    for i, ch in enumerate(text[start:], start=start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
    raise AssertionError(f"ADR-0010: unbalanced braces for {name!r}")


def _progress_status(bp, block_id: str, profile: AppConfig) -> Mapping[str, Any]:
    """Poll the block’s progress-status seam (ADR-0010 transport)."""
    fn = _require(bp, "progress_status")
    result = fn(block_id, profile)
    if not isinstance(result, Mapping):
        raise AssertionError(
            "ADR-0010: progress_status must return a mapping "
            f"(got {type(result).__name__})"
        )
    return result


def _in_progress(status: Mapping[str, Any]) -> bool:
    if "in_progress" in status:
        return bool(status["in_progress"])
    if "running" in status:
        return bool(status["running"])
    return str(status.get("status") or "").lower() in {
        "running",
        "in_progress",
        "busy",
    }


def _phase_text(status: Mapping[str, Any]) -> str:
    for key in ("phase", "stage_message", "stage", "message"):
        value = status.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    return ""


def _status_message(status: Mapping[str, Any]) -> str:
    for key in ("message", "status_text", "stage_message"):
        value = status.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    phase = _phase_text(status)
    eta = _eta_seconds(status)
    if phase and eta is not None and eta > 0:
        return f"{phase}. Estimated time left: placeholder"
    return phase


def _shared_status_chrome_text(status: Mapping[str, Any]) -> str:
    """Text that drives the shared after-Copy status area (not exception strings)."""
    for key in ("message", "status_text", "chrome_status", "shared_status", "error"):
        value = status.get(key)
        if value is None:
            continue
        text = str(value).strip()
        if text:
            return text
    raise AssertionError(
        "ADR-0010: progress-status must carry shared-status chrome text "
        "(message / status_text / chrome_status / shared_status / error)"
    )


def _eta_seconds(status: Mapping[str, Any]) -> float | None:
    for key in ("eta_seconds", "eta_s", "eta"):
        if key not in status:
            continue
        value = status[key]
        if value is None:
            return None
        try:
            return float(value)
        except (TypeError, ValueError) as exc:
            raise AssertionError(
                f"ADR-0010: progress_status.{key} must be numeric or null"
            ) from exc
    return None


def _seed_measurable_eta(bp, block_id: str, profile: AppConfig) -> None:
    """Given: enough timing signal that a soft ETA is measurable."""
    record = _require(bp, "record_progress_timing_sample")
    for seconds in (120.0, 130.0, 140.0):
        record(block_id, profile, seconds)


def _assert_soft_eta_minutes_or_coarser(test: unittest.TestCase, text: str, msg: str) -> None:
    test.assertRegex(text, SOFT_ETA_MINUTES, msg=f"{msg}: soft ETA in whole minutes or coarser")
    test.assertNotRegex(
        text,
        SECOND_PRECISION,
        msg=f"{msg}: soft ETA must not use second-precision countdown",
    )


def _assert_no_unknown_time_cue(test: unittest.TestCase, text: str, msg: str) -> None:
    test.assertNotRegex(text, UNKNOWN_TIME_CUE, msg=f"{msg}: no explicit unknown-time cue")


def _assert_phase_named(test: unittest.TestCase, text: str, phase: str, msg: str) -> None:
    test.assertRegex(
        text,
        re.compile(re.escape(phase), re.I),
        msg=f"{msg}: status must name phase {phase!r}",
    )
    test.assertFalse(
        OPAQUE_BUSY_ONLY.match(text.strip() or ""),
        msg=f"{msg}: opaque busy alone is not enough once phase {phase!r} is known",
    )


def _assert_js_polls_progress_into_shared_status(test: unittest.TestCase, html: str, msg: str) -> None:
    """Then helper: UI learns phase/ETA by polling progress-status into after-Copy status."""
    poll_names = (
        "pollBootstrapProgressStatus",
        "pollPortraitProgressStatus",
        "pollBlockProgressStatus",
    )
    poll_body = None
    poll_name = None
    for name in poll_names:
        try:
            poll_body = _extract_js_function_body(html, name)
            poll_name = name
            break
        except AssertionError:
            continue
    test.assertIsNotNone(
        poll_body,
        msg=(
            f"{msg}: dashboard must poll progress-status "
            f"(expected one of {poll_names})"
        ),
    )
    assert poll_body is not None and poll_name is not None
    test.assertRegex(
        poll_body,
        r"/api/portrait/[^'\"]*progress",
        msg=f"{msg}: {poll_name} must GET a portrait progress-status URL",
    )
    test.assertRegex(
        poll_body,
        r"status\.textContent\s*=",
        msg=f"{msg}: {poll_name} must write polled progress into shared status after Copy",
    )
    # Phase advances only from server-confirmed progress — not a client-only phase script.
    test.assertNotRegex(
        poll_body,
        r"phases?\s*=\s*\[\s*['\"]translating",
        msg=f"{msg}: client must not invent a canned SI phase sequence",
    )
    action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
    test.assertRegex(
        action_js,
        re.compile(re.escape(poll_name)),
        msg=f"{msg}: Generate/Update must start progress-status polling",
    )


def _assert_js_same_tab_busy_disables_generate_and_update(
    test: unittest.TestCase, html: str, msg: str
) -> None:
    """Then: while prepare in flight, both Generate and Update disabled; no blocking alert."""
    action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
    test.assertRegex(
        action_js,
        r"prepareInFlight",
        msg=f"{msg}: prepare-in-flight busy lock required",
    )
    # Both chrome controls must be disabled — not only the clicked button.
    gen_disabled = re.search(
        r"(?:querySelector\([^)]*btn-block-generate[^)]*\)|btn-block-generate)"
        r"[\s\S]{0,160}?\.disabled\s*=\s*true",
        action_js,
        flags=re.I,
    )
    upd_disabled = re.search(
        r"(?:querySelector\([^)]*btn-block-update[^)]*\)|btn-block-update)"
        r"[\s\S]{0,160}?\.disabled\s*=\s*true",
        action_js,
        flags=re.I,
    )
    both_via_shared = re.search(
        r"(?:\[|\()\s*[`'\"]\.btn-block-generate[`'\"]\s*,\s*[`'\"]\.btn-block-update[`'\"]"
        r"|[`'\"]\.btn-block-update[`'\"]\s*,\s*[`'\"]\.btn-block-generate[`'\"]",
        action_js,
        flags=re.I,
    ) and re.search(r"\.disabled\s*=\s*true", action_js)
    test.assertTrue(
        bool((gen_disabled and upd_disabled) or both_via_shared),
        msg=(
            f"{msg}: while prepare is in flight, both Generate and Update on that "
            "card must be disabled (unavailable) — observable same-tab busy"
        ),
    )
    early = re.search(
        r"prepareInFlight[\s\S]{0,240}?return\s*;",
        action_js,
    )
    test.assertIsNotNone(
        early,
        msg=f"{msg}: same-tab prepare-in-flight must refuse a second start without proceeding",
    )
    test.assertNotIn(
        "alert(",
        early.group(0),
        msg=f"{msg}: no blocking alert is required for same-tab busy",
    )


def _mock_llm(return_text: str = "Draft line"):
    llm = MagicMock()
    llm.generate.return_value = return_text
    return llm


def _create_portrait_client(tmpdir: str, profile: AppConfig, db_path: str) -> TestClient:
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


class _Adr0010Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        os.makedirs(os.path.join(self.tmpdir, "outbox"), exist_ok=True)
        ensure_db(self.db_path)
        _write(self.cv_path, "Senior Python engineer collaborates on APIs.")
        _insert_applied(self.db_path, "https://example.com/adr0010")

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str) -> AppConfig:
        return _profile_with_langs(
            *langs,
            portrait_path=self.portrait_path,
            cv_path=self.cv_path,
        )

    def _hold_prepare_at_calling_model(
        self,
        bp,
        profile: AppConfig,
        *,
        block_id: str = SI_BLOCK,
        mode: str = "generate",
    ):
        """Start prepare in a thread; return once LLM generate is entered (phase = calling model)."""
        started = threading.Event()
        release = threading.Event()
        errors: list[BaseException] = []

        def _slow_generate(prompt, max_tokens=0, **_kwargs):
            started.set()
            if not release.wait(timeout=8):
                raise TimeoutError("ADR-0010: release not signaled")
            return "Held draft"

        llm = MagicMock()
        llm.generate.side_effect = _slow_generate

        def _run():
            try:
                if mode == "update":
                    bp.prepare_update(block_id, self.db_path, profile, llm)
                else:
                    bp.prepare_generate(block_id, self.db_path, profile, llm)
            except BaseException as exc:  # noqa: BLE001 — collect for caller
                errors.append(exc)

        thread = threading.Thread(target=_run)
        thread.start()
        self.assertTrue(
            started.wait(timeout=8),
            msg="ADR-0010: prepare never reached calling-model (LLM generate)",
        )
        return thread, release, errors


# ---------------------------------------------------------------------------
# S1 — Live phase and soft ETA in shared status during Generate/Update
# ---------------------------------------------------------------------------


class Adr0010S1LivePhaseAndEtaTest(_Adr0010Case):
    def test_adr0010_s1_success_phase_and_soft_eta_after_copy(self):
        """ADR-0010 S1 Success: in progress, phase P known, soft ETA measurable → status after Copy shows phase P + soft ETA (whole minutes or coarser); buttons consecutive."""
        profile = self._profile("da")
        bp = _bootstrap()
        _seed_measurable_eta(bp, SI_BLOCK, profile)
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        _assert_ltr_generate_update_save_copy(
            self,
            toolbar,
            msg="ADR-0010 S1 Success: Generate→Update→Save→Copy consecutive",
        )
        self.assertIn(
            "block-status",
            _status_element_after_copy(toolbar),
            msg="ADR-0010 S1 Success: shared status after Copy required",
        )
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S1 Success",
        )

        thread, release, errors = self._hold_prepare_at_calling_model(bp, profile)
        try:
            status = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(status),
                msg="ADR-0010 S1 Success: progress-status must report in progress",
            )
            # Then: viewed shared status after Copy shows phase P AND soft ETA
            # (phase-only chrome must not pass).
            chrome = _shared_status_chrome_text(status)
            _assert_phase_named(
                self,
                chrome,
                SI_PHASE_CALLING,
                msg="ADR-0010 S1 Success: shared status after Copy",
            )
            _assert_soft_eta_minutes_or_coarser(
                self,
                chrome,
                msg="ADR-0010 S1 Success: shared status after Copy",
            )
            eta = _eta_seconds(status)
            self.assertIsNotNone(
                eta,
                msg="ADR-0010 S1 Success: soft ETA must be measurable (eta present)",
            )
            self.assertGreater(
                float(eta),
                0,
                msg="ADR-0010 S1 Success: measurable soft ETA must be positive",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertFalse(errors, msg=f"ADR-0010 S1 Success: first prepare failed: {errors}")

    def test_adr0010_s1_empty_phase_only_when_eta_not_measurable(self):
        """ADR-0010 S1 Empty: in progress, phase P, ETA not measurable → phase P only; no numeric countdown; no explicit unknown cue; buttons consecutive."""
        profile = self._profile("da")
        bp = _bootstrap()
        # Do not seed timing samples — ETA must not be measurable.
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        _assert_ltr_generate_update_save_copy(
            self,
            toolbar,
            msg="ADR-0010 S1 Empty (no ETA): buttons consecutive",
        )
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S1 Empty (no ETA)",
        )

        thread, release, errors = self._hold_prepare_at_calling_model(bp, profile)
        try:
            status = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(status),
                msg="ADR-0010 S1 Empty (no ETA): must be in progress",
            )
            phase = _phase_text(status)
            message = _status_message(status)
            _assert_phase_named(
                self,
                phase or message,
                SI_PHASE_CALLING,
                msg="ADR-0010 S1 Empty (no ETA)",
            )
            eta = _eta_seconds(status)
            self.assertTrue(
                eta is None or float(eta) <= 0,
                msg="ADR-0010 S1 Empty (no ETA): eta must not be measurable",
            )
            combined = f"{phase}\n{message}"
            self.assertNotRegex(
                combined,
                SOFT_ETA_MINUTES,
                msg="ADR-0010 S1 Empty (no ETA): no ETA clause when not measurable",
            )
            self.assertNotRegex(
                combined,
                SECOND_PRECISION,
                msg="ADR-0010 S1 Empty (no ETA): no numeric countdown / second-precision timer",
            )
            _assert_no_unknown_time_cue(
                self,
                combined,
                msg="ADR-0010 S1 Empty (no ETA)",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertFalse(errors, msg=f"ADR-0010 S1 Empty (no ETA): prepare failed: {errors}")

    def test_adr0010_s1_empty_idle_no_in_progress_phase_label(self):
        """ADR-0010 S1 Empty: idle → no in-progress prepare-phase label."""
        profile = self._profile("da")
        bp = _bootstrap()
        status = _progress_status(bp, SI_BLOCK, profile)
        self.assertFalse(
            _in_progress(status),
            msg="ADR-0010 S1 Empty (idle): progress-status must not report in progress",
        )
        message = _status_message(status)
        phase = _phase_text(status)
        combined = f"{message}\n{phase}".strip()
        for named in SI_NAMED_PHASES:
            self.assertNotRegex(
                combined,
                re.compile(re.escape(named), re.I),
                msg=(
                    f"ADR-0010 S1 Empty (idle): must not show in-progress prepare-phase "
                    f"label {named!r}"
                ),
            )
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        status_el = _status_element_after_copy(toolbar)
        for named in SI_NAMED_PHASES:
            self.assertNotRegex(
                status_el,
                re.compile(re.escape(named), re.I),
                msg=(
                    f"ADR-0010 S1 Empty (idle): shared status must not embed "
                    f"in-progress phase {named!r}"
                ),
            )
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S1 Empty (idle)",
        )

    def test_adr0010_s1_failure_error_replaces_in_progress_phase(self):
        """ADR-0010 S1 Failure: run fails → error replaces in-progress phase in same shared status after Copy."""
        profile = self._profile("da")
        bp = _bootstrap()
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        _assert_ltr_generate_update_save_copy(
            self,
            toolbar,
            msg="ADR-0010 S1 Failure (run fails): buttons consecutive with status after Copy",
        )
        self.assertIn(
            "block-status",
            _status_element_after_copy(toolbar),
            msg="ADR-0010 S1 Failure (run fails): shared status after Copy",
        )
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S1 Failure (run fails)",
        )
        action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
        catch_match = re.search(r"catch\s*\(\s*(\w+)\s*\)\s*\{", action_js)
        self.assertIsNotNone(
            catch_match,
            msg="ADR-0010 S1 Failure (run fails): catch path required for error chrome",
        )
        catch_start = catch_match.end() - 1
        depth = 0
        catch_body = ""
        for i, ch in enumerate(action_js[catch_start:], start=catch_start):
            if ch == "{":
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    catch_body = action_js[catch_start + 1 : i]
                    break
        err_name = catch_match.group(1)
        self.assertRegex(
            catch_body,
            rf"status\.textContent\s*=\s*(?!['\"]\s*['\"])[^;]*{re.escape(err_name)}\.message",
            msg=(
                "ADR-0010 S1 Failure (run fails): error must replace in-progress phase "
                "in the same shared status after Copy"
            ),
        )

        llm = MagicMock()
        llm.generate.side_effect = RuntimeError("model exploded for ADR-0010")
        with self.assertRaises(Exception):
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        status = _progress_status(bp, SI_BLOCK, profile)
        self.assertFalse(
            _in_progress(status),
            msg="ADR-0010 S1 Failure (run fails): progress-status must leave in-progress after failure",
        )
        # Then: error text in the same shared status after Copy (not exception-only).
        chrome = _shared_status_chrome_text(status)
        self.assertNotRegex(
            chrome,
            re.compile(re.escape(SI_PHASE_CALLING), re.I),
            msg=(
                "ADR-0010 S1 Failure (run fails): in-progress phase must be replaced "
                "in shared status after Copy"
            ),
        )
        self.assertRegex(
            chrome,
            r"(?i)explod|fail|error",
            msg=(
                "ADR-0010 S1 Failure (run fails): shared status after Copy must show "
                "error text (not merely that an exception was raised)"
            ),
        )

    def test_adr0010_s1_failure_concurrent_refused_progress_still_reports_phase(self):
        """ADR-0010 S1 Failure: same-tab both Generate+Update disabled; server refuse; progress still first phase; others usable."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 1, 1))
        bp.set_last_generated_day("reflection", profile, date(2026, 1, 1))
        html = _render_portrait_page(self.tmpdir, profile)
        _assert_js_same_tab_busy_disables_generate_and_update(
            self,
            html,
            msg="ADR-0010 S1 Failure (concurrent)",
        )

        thread, release, errors = self._hold_prepare_at_calling_model(
            bp, profile, mode="update"
        )
        try:
            first = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(first),
                msg="ADR-0010 S1 Failure (concurrent): first run must be in progress",
            )
            first_phase = _phase_text(first)
            _assert_phase_named(
                self,
                first_phase,
                SI_PHASE_CALLING,
                msg="ADR-0010 S1 Failure (concurrent): first run phase",
            )
            with self.assertRaises(Exception) as ctx:
                bp.prepare_generate(SI_BLOCK, self.db_path, profile, _mock_llm("Concurrent"))
            self.assertRegex(
                str(ctx.exception).lower(),
                r"busy|conflict|in progress|locked",
                msg=(
                    "ADR-0010 S1 Failure (concurrent): concurrent request that reaches "
                    "the server refused with observable busy/conflict (incl. multi-tab)"
                ),
            )
            during = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(during),
                msg=(
                    "ADR-0010 S1 Failure (concurrent): progress-status must still report "
                    "first run in progress (not idle / not fabricated idle)"
                ),
            )
            _assert_phase_named(
                self,
                _phase_text(during),
                SI_PHASE_CALLING,
                msg="ADR-0010 S1 Failure (concurrent): still first run’s phase",
            )
            other = bp.prepare_generate(
                "reflection", self.db_path, profile, _mock_llm("Ref ok")
            )
            self.assertIn(
                "draft",
                other,
                msg="ADR-0010 S1 Failure (concurrent): other blocks’ chrome remain usable",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertFalse(
            errors,
            msg=f"ADR-0010 S1 Failure (concurrent): first prepare failed: {errors}",
        )


# ---------------------------------------------------------------------------
# S2 — Self-introduction phases mirror prepare product language
# ---------------------------------------------------------------------------


class Adr0010S2SelfIntroductionPhasesTest(_Adr0010Case):
    def test_adr0010_s2_success_named_prepare_phase_in_status(self):
        """ADR-0010 S2 Success: SI on a named prepare phase → status names that phase in product language (not opaque busy alone); after Copy; buttons consecutive."""
        profile = self._profile("da")
        bp = _bootstrap()
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        _assert_ltr_generate_update_save_copy(
            self,
            toolbar,
            msg="ADR-0010 S2 Success: buttons consecutive",
        )
        self.assertIn(
            "block-status",
            _status_element_after_copy(toolbar),
            msg="ADR-0010 S2 Success: status sits after Copy",
        )
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S2 Success",
        )

        thread, release, errors = self._hold_prepare_at_calling_model(bp, profile)
        try:
            status = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(_in_progress(status), msg="ADR-0010 S2 Success: in progress")
            text = _status_message(status) or _phase_text(status)
            matched = [
                name
                for name in SI_NAMED_PHASES
                if re.search(re.escape(name), text, flags=re.I)
            ]
            self.assertEqual(
                matched,
                [SI_PHASE_CALLING],
                msg=(
                    "ADR-0010 S2 Success: status must name the current SI prepare phase "
                    f"in product language (got {text!r})"
                ),
            )
            self.assertFalse(
                OPAQUE_BUSY_ONLY.match(text.strip()),
                msg="ADR-0010 S2 Success: not opaque busy alone",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertFalse(errors, msg=f"ADR-0010 S2 Success: prepare failed: {errors}")

    def test_adr0010_s2_failure_named_phase_replaced_by_error(self):
        """ADR-0010 S2 Failure: SI run fails → named phase replaced by error after Copy; buttons consecutive."""
        profile = self._profile("da")
        bp = _bootstrap()
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        article = next(a for bid, a in _card_articles(panel) if bid == SI_BLOCK)
        toolbar = _toolbar_html(article)
        _assert_ltr_generate_update_save_copy(
            self,
            toolbar,
            msg="ADR-0010 S2 Failure: buttons consecutive",
        )
        self.assertIn(
            "block-status",
            _status_element_after_copy(toolbar),
            msg="ADR-0010 S2 Failure: status after Copy",
        )
        action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
        self.assertRegex(
            action_js,
            r"status\.textContent\s*=\s*.*(?:err\.message|error)",
            msg=(
                "ADR-0010 S2 Failure: named in-progress phase replaced by error in "
                "shared status after Copy"
            ),
        )

        seen_phase = threading.Event()
        release = threading.Event()
        errors: list[BaseException] = []

        def _fail_after_phase(prompt, max_tokens=0, **_kwargs):
            seen_phase.set()
            release.wait(timeout=5)
            raise RuntimeError("SI model failed during named phase")

        llm = MagicMock()
        llm.generate.side_effect = _fail_after_phase

        def _run():
            try:
                bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        thread = threading.Thread(target=_run)
        thread.start()
        try:
            self.assertTrue(seen_phase.wait(timeout=8))
            mid = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(mid),
                msg="ADR-0010 S2 Failure: named phase in progress",
            )
            _assert_phase_named(
                self,
                _phase_text(mid) or _status_message(mid),
                SI_PHASE_CALLING,
                msg="ADR-0010 S2 Failure: named prepare phase before fail",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertTrue(errors, msg="ADR-0010 S2 Failure: SI run must fail")
        after = _progress_status(bp, SI_BLOCK, profile)
        self.assertFalse(
            _in_progress(after),
            msg="ADR-0010 S2 Failure: not in progress after error",
        )
        # Then: named phase replaced by error in shared status after Copy.
        chrome = _shared_status_chrome_text(after)
        self.assertNotRegex(
            chrome,
            re.compile(re.escape(SI_PHASE_CALLING), re.I),
            msg="ADR-0010 S2 Failure: named phase must not remain in shared status",
        )
        self.assertRegex(
            chrome,
            r"(?i)fail|error|explod",
            msg=(
                "ADR-0010 S2 Failure: shared status after Copy must show error text "
                "(not only that the phase label is gone / exception matched)"
            ),
        )


# ---------------------------------------------------------------------------
# S3 — Progress observed by polling
# ---------------------------------------------------------------------------


class Adr0010S3ProgressPollingTest(_Adr0010Case):
    def test_adr0010_s3_success_poll_before_after_phase_advance(self):
        """ADR-0010 S3 Success: poll before/after P1→P2 → earlier poll P1, later P2; phase changes only when progress-status reports new phase."""
        profile = self._profile("da")
        bp = _bootstrap()
        html = _render_portrait_page(self.tmpdir, profile)
        _assert_js_polls_progress_into_shared_status(
            self,
            html,
            msg="ADR-0010 S3 Success",
        )

        # Force a real letter so translate→…→model phases exist.
        job = _insert_applied(
            self.db_path, "https://example.com/adr0010-phases", company="PhaseCo"
        )
        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute(
                "UPDATE jobs SET cover_letter=?, cover_letter_requested=1 WHERE id=?",
                (
                    "Kære ansøger,\nDansk brev til fase-test med unik tone.",
                    int(job),
                ),
            )
            conn.commit()
        finally:
            conn.close()

        translate_entered = threading.Event()
        translate_release = threading.Event()
        model_entered = threading.Event()
        model_release = threading.Event()
        errors: list[BaseException] = []

        real_translate = None
        try:
            prep_mod = importlib.import_module(
                "spejder.workflows.bootstrap_blocks_prepare"
            )
            real_translate = prep_mod._translate_letter_to_english
        except Exception as exc:  # noqa: BLE001
            raise AssertionError(
                "ADR-0010 S3 Success: letter-translate seam required for P1"
            ) from exc

        def _blocking_translate(letter, profile_arg):
            translate_entered.set()
            if not translate_release.wait(timeout=8):
                raise TimeoutError("ADR-0010: translate release missing")
            return real_translate(letter, profile_arg)

        def _slow_generate(prompt, max_tokens=0, **_kwargs):
            model_entered.set()
            if not model_release.wait(timeout=8):
                raise TimeoutError("ADR-0010: model release missing")
            return "Phase-advanced draft"

        llm = MagicMock()
        llm.generate.side_effect = _slow_generate

        def _run():
            try:
                bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        with patch(
            "spejder.workflows.bootstrap_blocks_prepare._translate_letter_to_english",
            side_effect=_blocking_translate,
        ):
            thread = threading.Thread(target=_run)
            thread.start()
            self.assertTrue(
                translate_entered.wait(timeout=8),
                msg="ADR-0010 S3 Success: never entered translating-letters phase",
            )
            early = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(_in_progress(early), msg="ADR-0010 S3 Success: early poll in progress")
            early_phase = _phase_text(early) or _status_message(early)
            _assert_phase_named(
                self,
                early_phase,
                SI_PHASE_TRANSLATING,
                msg="ADR-0010 S3 Success: earlier poll phase P1",
            )
            self.assertNotRegex(
                early_phase,
                re.compile(re.escape(SI_PHASE_CALLING), re.I),
                msg="ADR-0010 S3 Success: earlier poll must not already show P2",
            )

            # Client must not advance phase without a new progress-status response:
            # re-poll before releasing translate — still P1.
            still_early = _progress_status(bp, SI_BLOCK, profile)
            still_text = _phase_text(still_early) or _status_message(still_early)
            _assert_phase_named(
                self,
                still_text,
                SI_PHASE_TRANSLATING,
                msg="ADR-0010 S3 Success: phase unchanged until progress-status reports advance",
            )

            translate_release.set()
            self.assertTrue(
                model_entered.wait(timeout=8),
                msg="ADR-0010 S3 Success: never reached calling-model phase P2",
            )
            later = _progress_status(bp, SI_BLOCK, profile)
            later_phase = _phase_text(later) or _status_message(later)
            _assert_phase_named(
                self,
                later_phase,
                SI_PHASE_CALLING,
                msg="ADR-0010 S3 Success: later poll phase P2",
            )
            self.assertNotRegex(
                later_phase,
                re.compile(re.escape(SI_PHASE_TRANSLATING), re.I),
                msg="ADR-0010 S3 Success: later poll must report P2 not P1",
            )
            model_release.set()
            thread.join(timeout=8)
        self.assertFalse(errors, msg=f"ADR-0010 S3 Success: prepare failed: {errors}")

        # API poll surface (same polling family).
        client = _create_portrait_client(self.tmpdir, profile, self.db_path)
        response = client.get(
            f"/api/portrait/progress-status?block_id={SI_BLOCK}"
        )
        self.assertEqual(
            response.status_code,
            200,
            msg="ADR-0010 S3 Success: progress-status API must exist for polling",
        )
        payload = response.json()
        self.assertFalse(
            _in_progress(payload),
            msg="ADR-0010 S3 Success: after run completes, poll reports not in progress",
        )

    def test_adr0010_s3_empty_idle_poll_no_fabricated_phase(self):
        """ADR-0010 S3 Empty: idle poll → not in progress; no fabricated phase."""
        profile = self._profile("da")
        bp = _bootstrap()
        status = _progress_status(bp, SI_BLOCK, profile)
        self.assertFalse(
            _in_progress(status),
            msg="ADR-0010 S3 Empty: idle poll indicates not in progress",
        )
        text = f"{_phase_text(status)}\n{_status_message(status)}"
        for named in SI_NAMED_PHASES:
            self.assertNotRegex(
                text,
                re.compile(re.escape(named), re.I),
                msg=f"ADR-0010 S3 Empty: no fabricated in-progress phase {named!r}",
            )

        client = _create_portrait_client(self.tmpdir, profile, self.db_path)
        response = client.get(
            f"/api/portrait/progress-status?block_id={SI_BLOCK}"
        )
        self.assertEqual(
            response.status_code,
            200,
            msg="ADR-0010 S3 Empty: progress-status poll endpoint required",
        )
        payload = response.json()
        self.assertFalse(
            _in_progress(payload),
            msg="ADR-0010 S3 Empty: API idle poll not in progress",
        )
        api_text = f"{_phase_text(payload)}\n{_status_message(payload)}"
        for named in SI_NAMED_PHASES:
            self.assertNotRegex(
                api_text,
                re.compile(re.escape(named), re.I),
                msg=f"ADR-0010 S3 Empty: API must not fabricate phase {named!r}",
            )

    def test_adr0010_s3_failure_concurrent_refuse_poll_reports_first_phase(self):
        """ADR-0010 S3 Failure: same-tab both Generate+Update disabled; server refuse; poll reports first phase."""
        profile = self._profile("da")
        bp = _bootstrap()
        bp.set_last_generated_day(SI_BLOCK, profile, date(2026, 1, 1))
        html = _render_portrait_page(self.tmpdir, profile)
        _assert_js_same_tab_busy_disables_generate_and_update(
            self,
            html,
            msg="ADR-0010 S3 Failure (concurrent)",
        )

        thread, release, errors = self._hold_prepare_at_calling_model(
            bp, profile, mode="update"
        )
        try:
            with self.assertRaises(Exception) as ctx:
                bp.prepare_generate(SI_BLOCK, self.db_path, profile, _mock_llm("nope"))
            self.assertRegex(
                str(ctx.exception).lower(),
                r"busy|conflict|in progress|locked",
                msg=(
                    "ADR-0010 S3 Failure: concurrent request that reaches the server "
                    "refused with observable busy/conflict"
                ),
            )
            polled = _progress_status(bp, SI_BLOCK, profile)
            self.assertTrue(
                _in_progress(polled),
                msg=(
                    "ADR-0010 S3 Failure: progress-status poll must still report "
                    "first run in progress (not idle)"
                ),
            )
            _assert_phase_named(
                self,
                _phase_text(polled) or _status_message(polled),
                SI_PHASE_CALLING,
                msg="ADR-0010 S3 Failure: poll reports first run’s current phase",
            )

            client = _create_portrait_client(self.tmpdir, profile, self.db_path)
            response = client.get(
                f"/api/portrait/progress-status?block_id={SI_BLOCK}"
            )
            self.assertEqual(
                response.status_code,
                200,
                msg="ADR-0010 S3 Failure: progress-status API poll required while busy",
            )
            api_payload = response.json()
            self.assertTrue(
                _in_progress(api_payload),
                msg="ADR-0010 S3 Failure: API poll not idle while first run busy",
            )
            _assert_phase_named(
                self,
                _phase_text(api_payload) or _status_message(api_payload),
                SI_PHASE_CALLING,
                msg="ADR-0010 S3 Failure: API poll reports first run’s phase",
            )
        finally:
            release.set()
            thread.join(timeout=8)
        self.assertFalse(
            errors,
            msg=f"ADR-0010 S3 Failure: first prepare failed: {errors}",
        )


if __name__ == "__main__":
    unittest.main()
