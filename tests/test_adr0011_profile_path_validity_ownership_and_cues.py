"""ADR-0011 use-case tests: Profile path validity ownership, cues, Save gate, CV.

Integration / scenario tests only. Production seams expected via Profile path
validity ownership (profile_editor / profile API), Skills readiness chrome,
shared CV load, and Self-introduction prepare. Missing seams fail as
AssertionError (not collection / import errors).
"""

from __future__ import annotations

import importlib
import os
import re
import tempfile
import unittest
from contextlib import ExitStack
from typing import Any
from unittest.mock import MagicMock, patch

from fastapi.testclient import TestClient

from spejder.config import AppConfig
from spejder.core import resolve_user_path
from spejder.db import ensure_db
from spejder.managers.dashboard_manager import _render_html_dashboard
from spejder.parsers.cv_parser import load_cv_text
from spejder.server import create_app

SI_BLOCK = "portrait"
HAVE_USABLE = "have_usable_adr0011_marker"
CV_PERSON_TEXT = "ADR0011_CV_PERSON_TEXT Senior engineer collaborates on APIs."
MERGE_MARKER = "[CV_FILE "


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0011: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _require(mod, name: str, *, adr_label: str):
    obj = getattr(mod, name, None)
    if obj is None:
        raise AssertionError(f"ADR-0011: {adr_label} requires {name}")
    return obj


def _profile_editor():
    try:
        return importlib.import_module("spejder.managers.profile_editor")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0011: missing spejder.managers.profile_editor"
        ) from exc


def _require_path_validity_seams():
    """Load ADR-0011 Profile path-validity ownership seams (AssertionError if missing).

    Expected contract (Profile owns path validity; other panels query readiness):
    - check_profile_path_fields(profile, values=None)
        -> {
             "fields": {
               <path field>: {
                 "ok": bool,
                 "reason": str,          # short reason when invalid; empty when ok
                 "cue": "none"|"invalid",  # invalid-only; never green-on-valid
               },
               ...
             },
             "has_path_problems": bool,
             "status_text": str,  # reflects path-validity problems when they exist
           }
      Checks run on paths after Spejder resolve (resolve_user_path / workspace).
    - profile_path_readiness(profile)
        -> {
             "cv_readable": bool,
             "cv_empty": bool,
             "cv_hint": str,  # empty-CV or other-unreadable hint when not readable
           }
    - profile_save_chrome(profile, *, dirty: bool, values=None)
        -> {
             "save_clickable": bool,
             "confirm_and_allow_offered": bool,
           }
      Path-validity gate disables Save when problems exist (even if dirty).
      When every path empty-or-valid and dirty, Save is clickable.
      When empty-or-valid and not dirty, Save is not clickable.
      confirm-and-allow is never offered.
    - profile_session_startup(profile, *, unrelated_field_errors=None)
        -> {
             "open_profile_first": bool,
             "status_text": str,
             "field_cues": {name: {"cue": str, "reason": str}, ...},
           }
      Path problems → open Profile first with path-validity status/cues only.
      Empty optional model paths alone do not force Profile land.
    - profile_cv_for_use(profile)
        -> {"ok": bool, "text": str, "error": str, "readiness": <same as readiness>}
      Use-time re-check / content fetch for Skills sync-from-CV.
    - skills_sync_from_cv_chrome(readiness)
        -> {"enabled": bool, "hint": str}
      Enablement from Profile readiness flags only (no disk re-check here).
    """
    pe = _profile_editor()
    return {
        "check_profile_path_fields": _require(
            pe, "check_profile_path_fields", adr_label="profile_editor"
        ),
        "profile_path_readiness": _require(
            pe, "profile_path_readiness", adr_label="profile_editor"
        ),
        "profile_save_chrome": _require(
            pe, "profile_save_chrome", adr_label="profile_editor"
        ),
        "profile_session_startup": _require(
            pe, "profile_session_startup", adr_label="profile_editor"
        ),
        "profile_cv_for_use": _require(
            pe, "profile_cv_for_use", adr_label="profile_editor"
        ),
        "skills_sync_from_cv_chrome": _require(
            pe, "skills_sync_from_cv_chrome", adr_label="profile_editor"
        ),
    }


def _write(path: str, text: str) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


def _mock_llm(return_text: str = "I collaborate on APIs.") -> MagicMock:
    llm = MagicMock()
    llm.generate.return_value = return_text
    return llm


def _cv_section_from_prompt(prompt: str) -> str:
    marker = "CV TEXT:"
    if marker not in prompt:
        return ""
    after = prompt.split(marker, 1)[1]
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


def _prompt_from_llm(llm: MagicMock) -> str:
    if not llm.generate.called:
        raise AssertionError("ADR-0011: expected an LLM call")
    args, kwargs = llm.generate.call_args
    if args:
        return str(args[0])
    return str(kwargs.get("prompt", ""))


def _field_entry(result: dict[str, Any], name: str) -> dict[str, Any]:
    fields = result.get("fields") or {}
    entry = fields.get(name)
    if not isinstance(entry, dict):
        raise AssertionError(
            f"ADR-0011: path-validity result missing field entry for {name!r}"
        )
    return entry


def _assert_field_normal(entry: dict[str, Any], *, msg: str) -> None:
    cue = str(entry.get("cue") or "none")
    reason = str(entry.get("reason") or "").strip()
    ok = bool(entry.get("ok", cue == "none" and not reason))
    self_msg = msg
    if not ok or cue != "none" or reason:
        raise AssertionError(self_msg)
    if cue in {"valid", "valid_green", "green"} or "green" in cue:
        raise AssertionError(self_msg)


def _assert_field_invalid_cue(entry: dict[str, Any], *, msg: str) -> None:
    cue = str(entry.get("cue") or "")
    reason = str(entry.get("reason") or "").strip()
    if cue != "invalid" or not reason:
        raise AssertionError(msg)


def _sync_button_html(html: str) -> str:
    match = re.search(
        r"<button\b[^>]*\bid=[\"']btn-sync-from-cv[\"'][^>]*>.*?</button>",
        html,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0011: Skills sync-from-CV button missing")
    return match.group(0)


def _create_app(
    *,
    db_path: str,
    report_dir: str,
    profile_path: str,
    runtime_profile: AppConfig,
    model_path: str = "/fake/model.gguf",
):
    def _reload():
        fresh = AppConfig.load(profile_path)
        for key, value in fresh.model_dump().items():
            setattr(runtime_profile, key, value)

    def _persist():
        runtime_profile.save(profile_path)

    return create_app(
        db_path=db_path,
        profile_path=profile_path,
        runtime_profile=runtime_profile,
        model_path=model_path,
        report_dir=report_dir,
        get_title_translation_llm=lambda: None,
        persist_runtime_profile=_persist,
        reload_runtime_profile=_reload,
        queue_dashboard_rebuild=lambda reason="": None,
        cli_verbose=False,
    )


class _Adr0011Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self._env = patch.dict(os.environ, {"SPEJDER_WORKSPACE": self.tmpdir}, clear=False)
        self._env.start()
        self.inbox = os.path.join(self.tmpdir, "inbox")
        self.report_dir = os.path.join(self.tmpdir, "outbox")
        self.artifacts = os.path.join(self.tmpdir, "career_alert_artifacts")
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")
        self.cv_path = os.path.join(self.tmpdir, "CV.txt")
        self.profile_path = os.path.join(self.tmpdir, "profile.json")
        os.makedirs(self.inbox, exist_ok=True)
        os.makedirs(self.report_dir, exist_ok=True)
        os.makedirs(self.artifacts, exist_ok=True)
        ensure_db(self.db_path)
        _write(self.cv_path, CV_PERSON_TEXT)
        _write(self.portrait_path, "")

    def tearDown(self):
        self._env.stop()
        self._tmpdir.cleanup()

    def _valid_profile(self, **overrides) -> AppConfig:
        kwargs = {
            "default_inbox": self.inbox,
            "default_db": self.db_path,
            "default_report_dir": self.report_dir,
            "career_alert_artifacts_dir": self.artifacts,
            "default_portrait_path": self.portrait_path,
            "default_cv_path": self.cv_path,
            "default_model": "",
            "language_checker_model_path": "",
            "language_translation_model_1": "",
            "language_translation_model_2": "",
            "language_translation_model_3": "",
            "user_skills": [HAVE_USABLE, "python"],
            "missing_skills_suggestions": ["docker"],
        }
        kwargs.update(overrides)
        return AppConfig(**kwargs)

    def _render_dashboard(self, profile: AppConfig) -> str:
        out_html = os.path.join(self.tmpdir, "dashboard.html")
        _render_html_dashboard(
            [],
            [],
            [],
            out_html,
            "Test dashboard",
            runtime_profile=profile,
            db_path=self.db_path,
        )
        with open(out_html, encoding="utf-8") as handle:
            return handle.read()


# ---------------------------------------------------------------------------
# S1 — Path field cue after leave or change
# ---------------------------------------------------------------------------


class Adr0011S1PathFieldCueTest(_Adr0011Case):
    def test_adr0011_s1_success_empty_or_valid_path_field_looks_normal(self):
        """ADR-0011 S1 Success: empty-or-valid path after resolve → field normal.

        Field rules: inbox = existing dir; default_model empty OK; translation
        model paths empty OK or existing directory (not a file).
        """
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        # Relative form that Spejder resolves to the existing inbox directory.
        relative_inbox = "./inbox"
        self.assertTrue(
            os.path.isdir(resolve_user_path(relative_inbox)),
            "fixture: resolved inbox must exist",
        )
        translation_dir = os.path.join(self.tmpdir, "marian_model_dir")
        os.makedirs(translation_dir, exist_ok=True)
        # Relative form that Spejder resolves to that existing translation directory.
        relative_translation = "./marian_model_dir"
        self.assertTrue(
            os.path.isdir(resolve_user_path(relative_translation)),
            "fixture: resolved translation model path must be an existing directory",
        )
        result = seams["check_profile_path_fields"](
            profile,
            values={
                "default_inbox": relative_inbox,
                "default_model": "",
                "language_translation_model_1": "",
                "language_translation_model_2": relative_translation,
            },
        )
        inbox_entry = _field_entry(result, "default_inbox")
        model_entry = _field_entry(result, "default_model")
        empty_translation = _field_entry(result, "language_translation_model_1")
        dir_translation = _field_entry(result, "language_translation_model_2")
        _assert_field_normal(
            inbox_entry,
            msg=(
                "ADR-0011 S1 Success: field looks normal (no red border, no reason "
                "under the field, no green-on-valid) for empty-or-valid path after "
                "Spejder resolution"
            ),
        )
        _assert_field_normal(
            model_entry,
            msg=(
                "ADR-0011 S1 Success: empty optional model path looks normal "
                "(no red border, no reason, no green-on-valid)"
            ),
        )
        _assert_field_normal(
            empty_translation,
            msg=(
                "ADR-0011 S1 Success: empty translation model path looks normal "
                "(no red border, no reason, no green-on-valid)"
            ),
        )
        _assert_field_normal(
            dir_translation,
            msg=(
                "ADR-0011 S1 Success: translation model path that is an existing "
                "directory after Spejder resolution looks normal (that field’s rule; "
                "no red border, no reason, no green-on-valid)"
            ),
        )
        self.assertFalse(
            bool(result.get("has_path_problems")),
            msg="ADR-0011 S1 Success: empty-or-valid paths are not path problems",
        )

    def test_adr0011_s1_failure_invalid_path_red_border_reason_and_status(self):
        """ADR-0011 S1 Failure: invalid path → red border + short reason; status reflects."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        bad_inbox = os.path.join(self.tmpdir, "missing-inbox-dir")
        result = seams["check_profile_path_fields"](
            profile,
            values={"default_inbox": bad_inbox},
        )
        entry = _field_entry(result, "default_inbox")
        _assert_field_invalid_cue(
            entry,
            msg=(
                "ADR-0011 S1 Failure that matters: field shows a red border and a "
                "short reason under the field"
            ),
        )
        self.assertTrue(
            bool(result.get("has_path_problems")),
            msg="ADR-0011 S1 Failure that matters: invalid path is a path-validity problem",
        )
        status = str(result.get("status_text") or "").strip()
        self.assertTrue(
            status,
            msg=(
                "ADR-0011 S1 Failure that matters: Profile status reflects "
                "path-validity problems"
            ),
        )

    def test_adr0011_s1_failure_translation_file_path_invalid_cue(self):
        """ADR-0011 S1 Failure: translation path pointing at a file → invalid cue.

        Translation model paths require an existing directory; a file is invalid
        for that field’s rule after Spejder resolution.
        """
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        translation_file = os.path.join(self.tmpdir, "not_a_model_dir.bin")
        _write(translation_file, "not a translation model directory")
        self.assertTrue(
            os.path.isfile(resolve_user_path(translation_file)),
            "fixture: translation path must resolve to an existing file",
        )
        result = seams["check_profile_path_fields"](
            profile,
            values={"language_translation_model_1": translation_file},
        )
        entry = _field_entry(result, "language_translation_model_1")
        _assert_field_invalid_cue(
            entry,
            msg=(
                "ADR-0011 S1 Failure that matters: translation model path that points "
                "at a file shows a red border and a short reason under the field "
                "(invalid for that field’s rule after Spejder resolution)"
            ),
        )
        self.assertTrue(
            bool(result.get("has_path_problems")),
            msg=(
                "ADR-0011 S1 Failure that matters: translation path pointing at a "
                "file is a path-validity problem"
            ),
        )
        status = str(result.get("status_text") or "").strip()
        self.assertTrue(
            status,
            msg=(
                "ADR-0011 S1 Failure that matters: Profile status reflects "
                "path-validity problems"
            ),
        )

    def test_adr0011_s1_failure_file_model_paths_reject_directory(self):
        """ADR-0011 S1 Failure: default_model / language_checker directory → invalid.

        Those fields stay empty-or-existing-file; a directory is invalid for
        that field’s rule after Spejder resolution.
        """
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        model_dir = os.path.join(self.tmpdir, "gguf_as_directory")
        os.makedirs(model_dir, exist_ok=True)
        self.assertTrue(
            os.path.isdir(resolve_user_path(model_dir)),
            "fixture: model path must resolve to an existing directory",
        )
        result = seams["check_profile_path_fields"](
            profile,
            values={
                "default_model": model_dir,
                "language_checker_model_path": model_dir,
            },
        )
        for name in ("default_model", "language_checker_model_path"):
            entry = _field_entry(result, name)
            _assert_field_invalid_cue(
                entry,
                msg=(
                    f"ADR-0011 S1 Failure that matters: {name} pointing at a "
                    "directory shows a red border and a short reason under the "
                    "field (file rule after Spejder resolution)"
                ),
            )
        self.assertTrue(
            bool(result.get("has_path_problems")),
            msg=(
                "ADR-0011 S1 Failure that matters: directory paths for file-rule "
                "model fields are path-validity problems"
            ),
        )
        status = str(result.get("status_text") or "").strip()
        self.assertTrue(
            status,
            msg=(
                "ADR-0011 S1 Failure that matters: Profile status reflects "
                "path-validity problems"
            ),
        )


# ---------------------------------------------------------------------------
# S2 — Save gated by path readiness
# ---------------------------------------------------------------------------


class Adr0011S2SaveGateTest(_Adr0011Case):
    def test_adr0011_s2_success_dirty_all_paths_ok_save_clickable(self):
        """ADR-0011 S2 Success: all paths empty-or-valid + dirty → Save clickable."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        chrome = seams["profile_save_chrome"](profile, dirty=True)
        self.assertTrue(
            bool(chrome.get("save_clickable")),
            msg=(
                "ADR-0011 S2 Success: Save is clickable; the path-validity gate "
                "does not disable Save"
            ),
        )
        self.assertFalse(
            bool(chrome.get("confirm_and_allow_offered")),
            msg="ADR-0011 S2 Success: confirm-and-allow Save is not offered",
        )

    def test_adr0011_s2_empty_not_dirty_save_not_clickable(self):
        """ADR-0011 S2 Empty: all paths empty-or-valid + not dirty → Save not clickable."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        chrome = seams["profile_save_chrome"](profile, dirty=False)
        self.assertFalse(
            bool(chrome.get("save_clickable")),
            msg="ADR-0011 S2 Empty: Save is not clickable",
        )

    def test_adr0011_s2_failure_path_problem_dirty_save_blocked_no_confirm(self):
        """ADR-0011 S2 Failure: path problem + dirty → Save not clickable; no confirm-and-allow."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile(
            default_inbox=os.path.join(self.tmpdir, "no-such-inbox"),
        )
        chrome = seams["profile_save_chrome"](profile, dirty=True)
        self.assertFalse(
            bool(chrome.get("save_clickable")),
            msg=(
                "ADR-0011 S2 Failure that matters: Path-validity gate disables Save; "
                "Save is not clickable even though dirty"
            ),
        )
        self.assertFalse(
            bool(chrome.get("confirm_and_allow_offered")),
            msg=(
                "ADR-0011 S2 Failure that matters: confirm-and-allow Save is not offered"
            ),
        )


# ---------------------------------------------------------------------------
# S3 — Startup with path problems lands on Profile
# ---------------------------------------------------------------------------


class Adr0011S3StartupLandTest(_Adr0011Case):
    def test_adr0011_s3_success_path_problems_open_profile_first(self):
        """ADR-0011 S3 Success: path problems after read → session opens Profile first."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile(
            default_inbox=os.path.join(self.tmpdir, "no-such-inbox"),
        )
        startup = seams["profile_session_startup"](profile)
        self.assertTrue(
            bool(startup.get("open_profile_first")),
            msg=(
                "ADR-0011 S3 Success: Session opens on the Profile tab first"
            ),
        )
        status = str(startup.get("status_text") or "").strip()
        self.assertTrue(
            status,
            msg="ADR-0011 S3 Success: Profile status shown for those path problems",
        )
        cues = startup.get("field_cues") or {}
        inbox_cue = cues.get("default_inbox") or {}
        _assert_field_invalid_cue(
            {
                "cue": inbox_cue.get("cue"),
                "reason": inbox_cue.get("reason"),
                "ok": False,
            },
            msg=(
                "ADR-0011 S3 Success: invalid field cues are shown for those "
                "path problems"
            ),
        )

    def test_adr0011_s3_empty_empty_models_no_force_profile_land(self):
        """ADR-0011 S3 Empty: empty optional models, no path problems → do not force Profile."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile(
            default_model="",
            language_checker_model_path="",
            language_translation_model_1="",
            language_translation_model_2="",
            language_translation_model_3="",
        )
        startup = seams["profile_session_startup"](profile)
        self.assertFalse(
            bool(startup.get("open_profile_first")),
            msg=(
                "ADR-0011 S3 Empty: Session does not force landing on Profile for "
                "path-validity reasons"
            ),
        )

    def test_adr0011_s3_failure_path_and_unrelated_errors_cues_path_only(self):
        """ADR-0011 S3 Failure: path problems + unrelated errors → land Profile; path cues only."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile(
            default_inbox=os.path.join(self.tmpdir, "no-such-inbox"),
        )
        unrelated = {"min_score": "not a number for scoring"}
        startup = seams["profile_session_startup"](
            profile,
            unrelated_field_errors=unrelated,
        )
        self.assertTrue(
            bool(startup.get("open_profile_first")),
            msg="ADR-0011 S3 Failure that matters: Session opens on Profile first",
        )
        status = str(startup.get("status_text") or "").strip()
        # Positive: landing status must reflect path-validity problems (empty status fails).
        self.assertTrue(
            status,
            msg=(
                "ADR-0011 S3 Failure that matters: status used for this landing "
                "reflects path-validity problems only, not those unrelated field errors"
            ),
        )
        self.assertNotIn(
            "not a number for scoring",
            status,
            msg=(
                "ADR-0011 S3 Failure that matters: status used for this landing "
                "reflects path-validity problems only, not those unrelated field errors"
            ),
        )
        cues = startup.get("field_cues") or {}
        self.assertNotIn(
            "min_score",
            cues,
            msg=(
                "ADR-0011 S3 Failure that matters: cues used for this landing "
                "reflect path-validity problems only, not those unrelated field errors"
            ),
        )
        inbox_cue = cues.get("default_inbox") or {}
        _assert_field_invalid_cue(
            {
                "cue": inbox_cue.get("cue"),
                "reason": inbox_cue.get("reason"),
                "ok": False,
            },
            msg=(
                "ADR-0011 S3 Failure that matters: status and cues used for this "
                "landing reflect path-validity problems only, not those unrelated "
                "field errors"
            ),
        )


# ---------------------------------------------------------------------------
# S4 — Skills sync-from-CV readiness and use-time re-check
# ---------------------------------------------------------------------------


class Adr0011S4SkillsSyncFromCvTest(_Adr0011Case):
    def test_adr0011_s4_success_cv_readable_sync_enabled(self):
        """ADR-0011 S4 Success: CV readable → sync-from-CV enabled."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        readiness = seams["profile_path_readiness"](profile)
        self.assertTrue(
            bool(readiness.get("cv_readable")),
            msg="ADR-0011 S4 Success: Profile readiness reports the CV readable",
        )
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertTrue(
            bool(chrome.get("enabled")),
            msg="ADR-0011 S4 Success: Sync-from-CV is enabled",
        )
        html = self._render_dashboard(profile)
        btn = _sync_button_html(html)
        self.assertNotRegex(
            btn,
            r"\bdisabled\b",
            msg="ADR-0011 S4 Success: Sync-from-CV is enabled in Skills UI",
        )

    def test_adr0011_s4_success_sync_asks_profile_recheck_and_proceeds(self):
        """ADR-0011 S4 Success: CV readable → sync asks Profile re-check; proceeds."""
        import spejder.server.routers.skills as skills_router

        seams = _require_path_validity_seams()
        pe = _profile_editor()
        profile = self._valid_profile()
        profile.save(self.profile_path)
        asked: list[dict] = []

        def profile_cv_for_use_spy(prof, *args, **kwargs):
            result = seams["profile_cv_for_use"](prof, *args, **kwargs)
            asked.append(result)
            return result

        app = _create_app(
            db_path=self.db_path,
            report_dir=self.report_dir,
            profile_path=self.profile_path,
            runtime_profile=profile,
        )
        client = TestClient(app)
        with ExitStack() as stack:
            stack.enter_context(
                patch.object(pe, "profile_cv_for_use", side_effect=profile_cv_for_use_spy)
            )
            if hasattr(skills_router, "profile_cv_for_use"):
                stack.enter_context(
                    patch.object(
                        skills_router,
                        "profile_cv_for_use",
                        side_effect=profile_cv_for_use_spy,
                    )
                )
            stack.enter_context(
                patch(
                    "spejder.server.routers.skills.LocalLLM",
                    return_value=MagicMock(),
                )
            )
            mock_sync = stack.enter_context(
                patch(
                    "spejder.server.routers.skills.sync_user_skills",
                    return_value={
                        "ok": True,
                        "extracted": 1,
                        "total_user_skills": 2,
                        "top_extracted": ["Kubernetes"],
                    },
                )
            )
            stack.enter_context(
                patch(
                    "spejder.server.routers.skills.rescore_active_jobs",
                    return_value=0,
                )
            )
            response = client.post("/api/skill/sync-from-cv")

        self.assertTrue(
            asked,
            msg=(
                "ADR-0011 S4 Success: Skills asks Profile for last-minute re-check "
                "or content; sync proceeds from that content when the re-check succeeds"
            ),
        )
        use = asked[-1]
        self.assertTrue(
            bool(use.get("ok")),
            msg=(
                "ADR-0011 S4 Success: Skills asks Profile for last-minute re-check "
                "or content; sync proceeds from that content when the re-check succeeds"
            ),
        )
        profile_content = str(use.get("text") or "")
        self.assertIn(
            "ADR0011_CV_PERSON_TEXT",
            profile_content,
            msg=(
                "ADR-0011 S4 Success: Skills asks Profile for last-minute re-check "
                "or content; sync proceeds from that content when the re-check succeeds"
            ),
        )
        self.assertEqual(response.status_code, 200)
        self.assertTrue(
            response.json().get("ok"),
            msg=(
                "ADR-0011 S4 Success: sync proceeds from that content when the "
                "re-check succeeds"
            ),
        )
        mock_sync.assert_called_once()
        kwargs = mock_sync.call_args.kwargs if mock_sync.call_args else {}
        used_content = (
            kwargs.get("cv_text")
            or kwargs.get("content")
            or kwargs.get("cv_content")
            or kwargs.get("text")
        )
        self.assertEqual(
            used_content,
            profile_content,
            msg=(
                "ADR-0011 S4 Success: Skills asks Profile for last-minute re-check "
                "or content; sync proceeds from that content when the re-check succeeds"
            ),
        )

    def test_adr0011_s4_empty_cv_sync_disabled_with_empty_hint(self):
        """ADR-0011 S4 Empty: CV empty → sync disabled + empty hint."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile(default_cv_path="")
        readiness = seams["profile_path_readiness"](profile)
        self.assertTrue(
            bool(readiness.get("cv_empty")),
            msg="ADR-0011 S4 Empty: Profile readiness reports the CV empty",
        )
        self.assertFalse(
            bool(readiness.get("cv_readable")),
            msg="ADR-0011 S4 Empty: empty CV is not readable",
        )
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertFalse(
            bool(chrome.get("enabled")),
            msg="ADR-0011 S4 Empty: Sync-from-CV is disabled",
        )
        hint = str(chrome.get("hint") or readiness.get("cv_hint") or "").lower()
        self.assertRegex(
            hint,
            r"empty|no cv|cv path is empty|set a cv",
            msg="ADR-0011 S4 Empty: an empty-CV hint is shown",
        )

    def test_adr0011_s4_failure_unreadable_cv_sync_disabled_with_hint(self):
        """ADR-0011 S4 Failure: CV not readable (other) → sync disabled + unreadable hint."""
        seams = _require_path_validity_seams()
        missing = os.path.join(self.tmpdir, "missing-cv.txt")
        profile = self._valid_profile(default_cv_path=missing)
        readiness = seams["profile_path_readiness"](profile)
        self.assertFalse(
            bool(readiness.get("cv_readable")),
            msg=(
                "ADR-0011 S4 Failure that matters: Profile readiness reports the CV "
                "not readable for a reason other than empty"
            ),
        )
        self.assertFalse(
            bool(readiness.get("cv_empty")),
            msg="ADR-0011 S4 Failure that matters: non-empty path that is unreadable",
        )
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertFalse(
            bool(chrome.get("enabled")),
            msg="ADR-0011 S4 Failure that matters: Sync-from-CV is disabled",
        )
        hint = str(chrome.get("hint") or readiness.get("cv_hint") or "").strip()
        self.assertTrue(
            hint,
            msg=(
                "ADR-0011 S4 Failure that matters: a hint for that unreadable case "
                "is shown"
            ),
        )
        self.assertNotRegex(
            hint.lower(),
            r"^\s*empty\s*$",
            msg=(
                "ADR-0011 S4 Failure that matters: hint is for the unreadable case, "
                "not the empty-CV hint alone"
            ),
        )

    def test_adr0011_s4_failure_vanish_at_use_time_sync_fails_save_follows_readiness(self):
        """ADR-0011 S4 Failure: vanish at use time → sync fails; use-time hint; Save gate."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        profile.save(self.profile_path)
        readiness_before = seams["profile_path_readiness"](profile)
        self.assertTrue(
            bool(readiness_before.get("cv_readable")),
            msg="ADR-0011 S4 Failure that matters: readiness had reported the CV ready",
        )
        # Stale snapshot: ready before vanish — Save gate must not keep following this.
        stale_ready = bool(readiness_before.get("cv_readable"))
        os.remove(self.cv_path)

        # When: User runs sync-from-CV
        app = _create_app(
            db_path=self.db_path,
            report_dir=self.report_dir,
            profile_path=self.profile_path,
            runtime_profile=profile,
        )
        client = TestClient(app)
        with patch("spejder.server.routers.skills.LocalLLM", return_value=MagicMock()):
            with patch(
                "spejder.server.routers.skills.rescore_active_jobs",
                return_value=0,
            ):
                response = client.post("/api/skill/sync-from-cv")
        payload = response.json()
        self.assertFalse(
            bool(payload.get("ok")),
            msg="ADR-0011 S4 Failure that matters: Sync-from-CV does not succeed",
        )
        visible = " ".join(
            str(payload.get(key) or "")
            for key in ("error", "hint", "message", "status")
        ).strip()
        self.assertTrue(
            visible,
            msg=(
                "ADR-0011 S4 Failure that matters: a user-visible use-time error or "
                "hint is shown"
            ),
        )

        current_readiness = seams["profile_path_readiness"](profile)
        self.assertFalse(
            bool(current_readiness.get("cv_readable")),
            msg=(
                "ADR-0011 S4 Failure that matters: Save’s path-validity gate still "
                "follows current readiness flags only"
            ),
        )
        self.assertTrue(
            stale_ready and not current_readiness.get("cv_readable"),
            msg=(
                "ADR-0011 S4 Failure that matters: Save’s path-validity gate still "
                "follows current readiness flags only (not the stale ready flag)"
            ),
        )
        chrome = seams["profile_save_chrome"](profile, dirty=True)
        self.assertFalse(
            bool(chrome.get("save_clickable")),
            msg=(
                "ADR-0011 S4 Failure that matters: Sync-from-CV does not succeed; a "
                "user-visible use-time error or hint is shown; Save’s path-validity "
                "gate still follows current readiness flags only"
            ),
        )


# ---------------------------------------------------------------------------
# S5 — CV directory invalid and unusable for load
# ---------------------------------------------------------------------------


class Adr0011S5CvDirectoryAndFileTest(_Adr0011Case):
    def test_adr0011_s5_success_good_cv_file_normal_skills_enabled_no_merge(self):
        """ADR-0011 S5 Success: good CV file → field normal; Skills enabled; no merge."""
        seams = _require_path_validity_seams()
        profile = self._valid_profile()
        result = seams["check_profile_path_fields"](profile)
        entry = _field_entry(result, "default_cv_path")
        _assert_field_normal(
            entry,
            msg="ADR-0011 S5 Success: CV field looks normal",
        )
        readiness = seams["profile_path_readiness"](profile)
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertTrue(
            bool(chrome.get("enabled")),
            msg="ADR-0011 S5 Success: Skills sync-from-CV is enabled",
        )
        loaded = load_cv_text(self.cv_path)
        self.assertEqual(loaded, CV_PERSON_TEXT)
        self.assertNotIn(
            MERGE_MARKER,
            loaded,
            msg=(
                "ADR-0011 S5 Success: no directory merge and no merged multi-file "
                "corpus is produced"
            ),
        )

    def test_adr0011_s5_success_good_cv_file_included_in_si_write_input(self):
        """ADR-0011 S5 Success: good CV file → SI Generate/Update includes that file’s CV text."""
        profile = self._valid_profile()
        bp = _bootstrap()
        llm = _mock_llm(f"I collaborate. {CV_PERSON_TEXT}")
        result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        self.assertIn("draft", result)
        prompt = _prompt_from_llm(llm)
        cv_slice = _cv_section_from_prompt(prompt)
        self.assertEqual(
            cv_slice,
            CV_PERSON_TEXT,
            msg=(
                "ADR-0011 S5 Success: That file’s CV text is included in the write input"
            ),
        )
        self.assertNotIn(
            MERGE_MARKER,
            prompt,
            msg="ADR-0011 S5 Success: no merged multi-file corpus is produced",
        )

    def test_adr0011_s5_failure_cv_directory_invalid_cue(self):
        """ADR-0011 S5 Failure: CV directory → invalid cue; load unusable (no merge)."""
        cv_dir = os.path.join(self.tmpdir, "cv_folder")
        os.makedirs(cv_dir, exist_ok=True)
        _write(os.path.join(cv_dir, "a.txt"), "DIR_FILE_A_MARKER unique text")
        _write(os.path.join(cv_dir, "b.txt"), "DIR_FILE_B_MARKER other text")
        # Shared CV load is file-only — directory unusable (covers load side of S5).
        loaded = load_cv_text(cv_dir)
        self.assertFalse(
            str(loaded or "").strip(),
            msg=(
                "ADR-0011 S5 Failure that matters: shared CV load is file-only — "
                "directory unusable (no directory merge / no merged multi-file corpus)"
            ),
        )
        self.assertNotIn(MERGE_MARKER, str(loaded or ""))
        self.assertNotIn("DIR_FILE_A_MARKER", str(loaded or ""))
        self.assertNotIn("DIR_FILE_B_MARKER", str(loaded or ""))
        seams = _require_path_validity_seams()
        profile = self._valid_profile(default_cv_path=cv_dir)
        result = seams["check_profile_path_fields"](profile)
        entry = _field_entry(result, "default_cv_path")
        _assert_field_invalid_cue(
            entry,
            msg=(
                "ADR-0011 S5 Failure that matters: CV field shows invalid cue "
                "(red border + short reason); directory is not treated as valid"
            ),
        )

    def test_adr0011_s5_failure_cv_directory_usable_have_si_omits_skills_disabled(self):
        """ADR-0011 S5 Failure: CV directory + usable Have → SI omits CV; Skills disabled."""
        cv_dir = os.path.join(self.tmpdir, "cv_folder_have")
        os.makedirs(cv_dir, exist_ok=True)
        _write(os.path.join(cv_dir, "a.txt"), "DIR_MERGE_SHOULD_NOT_APPEAR")
        profile = self._valid_profile(
            default_cv_path=cv_dir,
            user_skills=[HAVE_USABLE, "python"],
        )
        bp = _bootstrap()
        llm = _mock_llm(f"I work with {HAVE_USABLE}.")
        try:
            result = bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        except Exception as exc:  # noqa: BLE001 — Then: continues, not refuse
            self.fail(
                "ADR-0011 S5 Failure that matters: Generate/Update continues when "
                f"usable Have exists (got {exc!r})"
            )
        prompt = _prompt_from_llm(llm)
        cv_slice = _cv_section_from_prompt(prompt)
        self.assertFalse(
            cv_slice.strip(),
            msg="ADR-0011 S5 Failure that matters: CV slice is omitted",
        )
        self.assertIn(HAVE_USABLE, prompt)
        self.assertNotIn(
            MERGE_MARKER,
            prompt,
            msg=(
                "ADR-0011 S5 Failure that matters: no merged multi-file corpus "
                "is produced"
            ),
        )
        self.assertNotIn("DIR_MERGE_SHOULD_NOT_APPEAR", prompt)
        self.assertIn("draft", result)
        seams = _require_path_validity_seams()
        readiness = seams["profile_path_readiness"](profile)
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertFalse(
            bool(chrome.get("enabled")),
            msg=(
                "ADR-0011 S5 Failure that matters: Skills sync-from-CV stays disabled"
            ),
        )

    def test_adr0011_s5_failure_cv_directory_unusable_have_si_refuses_skills_disabled(self):
        """ADR-0011 S5 Failure: CV directory + unusable Have → SI refuses; Skills disabled."""
        cv_dir = os.path.join(self.tmpdir, "cv_folder_no_have")
        os.makedirs(cv_dir, exist_ok=True)
        _write(os.path.join(cv_dir, "a.txt"), "DIR_MERGE_SHOULD_NOT_APPEAR")
        profile = self._valid_profile(
            default_cv_path=cv_dir,
            user_skills=[],
            missing_skills_suggestions=[],
        )
        bp = _bootstrap()
        llm = _mock_llm("should not be used")
        with self.assertRaises(Exception) as ctx:
            bp.prepare_generate(SI_BLOCK, self.db_path, profile, llm)
        err = str(ctx.exception)
        self.assertTrue(
            err.strip(),
            msg="ADR-0011 S5 Failure that matters: Generate/Update refuses",
        )
        self.assertNotIn(MERGE_MARKER, err)
        self.assertNotIn("DIR_MERGE_SHOULD_NOT_APPEAR", err)
        self.assertFalse(
            llm.generate.called,
            msg=(
                "ADR-0011 S5 Failure that matters: Generate/Update refuses; no merged "
                "multi-file corpus is produced"
            ),
        )
        seams = _require_path_validity_seams()
        readiness = seams["profile_path_readiness"](profile)
        chrome = seams["skills_sync_from_cv_chrome"](readiness)
        self.assertFalse(
            bool(chrome.get("enabled")),
            msg=(
                "ADR-0011 S5 Failure that matters: Skills sync-from-CV stays disabled"
            ),
        )


if __name__ == "__main__":
    unittest.main()
