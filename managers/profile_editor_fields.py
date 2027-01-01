"""Field metadata for the dashboard profile editor."""

from __future__ import annotations

import os
from typing import Any, Optional

from spejder.core import resolve_user_path

READONLY_FIELDS = frozenset(
    {
        "skill_bigram_toxicity_threshold",
        "bad_cloud_seeded",
    }
)

# Profile path-validity ownership (ADR-0011): field names + rule kinds.
PATH_FIELD_RULES: dict[str, str] = {
    "default_inbox": "existing_directory",
    "default_db": "creatable_file",
    "default_report_dir": "creatable_directory",
    "career_alert_artifacts_dir": "creatable_directory",
    "default_portrait_path": "creatable_file",
    "default_model": "optional_existing_file",
    "language_checker_model_path": "optional_existing_file",
    "language_translation_model_1": "optional_existing_directory",
    "language_translation_model_2": "optional_existing_directory",
    "language_translation_model_3": "optional_existing_directory",
    "default_cv_path": "optional_cv_file",
}

PATH_FIELD_NAMES = tuple(PATH_FIELD_RULES.keys())


def _ok_entry() -> dict[str, Any]:
    return {"ok": True, "reason": "", "cue": "none"}


def _invalid_entry(reason: str) -> dict[str, Any]:
    return {"ok": False, "reason": reason, "cue": "invalid"}


def _parent_creatable_or_writable(path: str) -> bool:
    """True when the parent of ``path`` exists and is writable, or can be created."""
    parent = os.path.dirname(os.path.abspath(path)) or os.path.abspath(os.sep)
    if os.path.isdir(parent):
        return os.access(parent, os.W_OK)
    walk = parent
    while walk and not os.path.exists(walk):
        nxt = os.path.dirname(walk)
        if nxt == walk:
            break
        walk = nxt
    return bool(walk) and os.path.isdir(walk) and os.access(walk, os.W_OK)


def check_resolved_path_rule(raw_value: Any, rule: str) -> dict[str, Any]:
    """Validate one path field after Spejder path resolution. Invalid-only cues."""
    text = "" if raw_value is None else str(raw_value).strip()

    if rule == "optional_existing_file":
        if not text:
            return _ok_entry()
        resolved = resolve_user_path(text)
        if os.path.isfile(resolved):
            return _ok_entry()
        if os.path.isdir(resolved):
            return _invalid_entry("must be an existing file, not a directory")
        return _invalid_entry("file not found")

    if rule == "optional_existing_directory":
        if not text:
            return _ok_entry()
        resolved = resolve_user_path(text)
        if os.path.isdir(resolved):
            return _ok_entry()
        if os.path.isfile(resolved):
            return _invalid_entry("must be an existing directory, not a file")
        return _invalid_entry("directory not found")

    if rule == "optional_cv_file":
        if not text:
            return _ok_entry()
        resolved = resolve_user_path(text)
        if os.path.isdir(resolved):
            return _invalid_entry("CV path must be a file, not a directory")
        if not os.path.isfile(resolved):
            return _invalid_entry("CV file not found")
        if not os.access(resolved, os.R_OK):
            return _invalid_entry("CV file is not readable")
        try:
            size = os.path.getsize(resolved)
        except OSError:
            return _invalid_entry("CV file is not readable")
        if size <= 0:
            return _invalid_entry("CV file is empty")
        # Non-empty PDF counts as a valid CV file; text layer checked at use time.
        if resolved.lower().endswith(".pdf"):
            return _ok_entry()
        try:
            with open(resolved, encoding="utf-8", errors="ignore") as handle:
                content = handle.read(64)
        except OSError:
            return _invalid_entry("CV file is not readable")
        if not content.strip():
            return _invalid_entry("CV file is empty")
        return _ok_entry()

    if not text:
        if rule == "existing_directory":
            return _invalid_entry("inbox path is required")
        if rule == "creatable_file":
            return _invalid_entry("path is required")
        if rule == "creatable_directory":
            return _invalid_entry("directory path is required")
        return _invalid_entry("path is required")

    resolved = resolve_user_path(text)

    if rule == "existing_directory":
        if os.path.isdir(resolved):
            return _ok_entry()
        if os.path.isfile(resolved):
            return _invalid_entry("must be an existing directory, not a file")
        return _invalid_entry("directory not found")

    if rule == "creatable_file":
        if os.path.exists(resolved):
            if os.path.isfile(resolved):
                return _ok_entry()
            return _invalid_entry("path exists but is not a file")
        if _parent_creatable_or_writable(resolved):
            return _ok_entry()
        return _invalid_entry("parent directory is not creatable or writable")

    if rule == "creatable_directory":
        if os.path.exists(resolved):
            if os.path.isdir(resolved):
                return _ok_entry()
            return _invalid_entry("path exists but is not a directory")
        if _parent_creatable_or_writable(resolved):
            return _ok_entry()
        return _invalid_entry("parent directory is not creatable or writable")

    return _invalid_entry("unknown path rule")

GROUP_ORDER = (
    "keywords_scoring",
    "paths",
    "llm_ingest",
    "server",
    "language",
    "skills",
    "career_alert",
    "portals",
    "auto_written",
)

GROUP_TITLES = {
    "keywords_scoring": "Keywords / scoring",
    "paths": "Paths",
    "llm_ingest": "LLM / ingest",
    "server": "Server",
    "language": "Language",
    "skills": "Skills learning / extraction",
    "career_alert": "Career-alert artifacts",
    "portals": "Job portals",
    "auto_written": "Auto-written (read-only)",
}


def _field(
    group: str,
    label: str,
    widget: str,
    *,
    readonly: bool = False,
    help: Optional[str] = None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "group": group,
        "label": label,
        "widget": widget,
        "readonly": readonly,
    }
    if help:
        entry["help"] = help
    return entry


# widget: checkbox | number | text | list_str | skill_patterns
PROFILE_FIELD_META: dict[str, dict[str, Any]] = {
    "include_keywords": _field(
        "keywords_scoring", "Include keywords", "list_str",
        help="One keyword per line. Boosts relevance when present in the job text.",
    ),
    "exclude_keywords": _field(
        "keywords_scoring", "Exclude keywords", "list_str",
        help="One keyword per line. Penalizes relevance when present.",
    ),
    "min_score": _field(
        "keywords_scoring", "Minimum score", "number",
        help="Jobs at or above this score are treated as relevant.",
    ),
    "learned_include_keywords": _field(
        "keywords_scoring", "Learned include keywords", "list_str",
    ),
    "learned_exclude_keywords": _field(
        "keywords_scoring", "Learned exclude keywords", "list_str",
    ),
    "report_max_relevant_positions": _field(
        "keywords_scoring", "Max relevant positions (report)", "number",
        help=(
            "Max non-hidden Relevant cards on the report "
            "(soft-hidden cards in that score range are included as extras)."
        ),
    ),
    "report_max_not_relevant_positions": _field(
        "keywords_scoring", "Max not-relevant positions (report)", "number",
        help=(
            "Max non-hidden Not relevant cards on the report "
            "(soft-hidden cards in that score range are included as extras)."
        ),
    ),
    "skill_match_weight": _field("keywords_scoring", "Skill match weight", "number"),
    "skill_missing_penalty": _field("keywords_scoring", "Skill missing penalty", "number"),
    "skill_unwanted_penalty": _field(
        "keywords_scoring", "Skill unwanted penalty", "number",
        help="Penalty per extracted skill marked Pass (0 disables).",
    ),
    "easy_apply_bonus": _field(
        "keywords_scoring", "Easy Apply bonus", "number",
        help="Extra relevance for LinkedIn Easy Apply (0 disables).",
    ),
    "applied_company_bonus": _field(
        "keywords_scoring", "Applied company bonus", "number",
        help="Extra relevance for companies with an active applied/interview pipeline (0 disables).",
    ),
    "missing_skills_max_items": _field(
        "keywords_scoring", "Missing skills max items", "number",
    ),
    "default_inbox": _field(
        "paths", "Inbox path", "text",
        help="Startup-bound: changing this takes effect after restarting serve-gui.",
    ),
    "default_db": _field(
        "paths", "Database path", "text",
        help="Startup-bound: changing this takes effect after restarting serve-gui.",
    ),
    "default_report_dir": _field(
        "paths", "Report directory", "text",
        help="Startup-bound: changing this takes effect after restarting serve-gui.",
    ),
    "default_model": _field(
        "paths", "Default LLM model path", "text",
        help="Path to local GGUF model. Some LLM uses may need a restart to pick up a new path.",
    ),
    "default_cv_path": _field("paths", "CV path", "text"),
    "default_portrait_path": _field("paths", "Portrait file path", "text"),
    "max_input_chars": _field("llm_ingest", "Max input characters", "number"),
    "n_ctx": _field(
        "llm_ingest", "Context window (n_ctx)", "number",
        help="LLM context size. New LocalLLM instances use the live value; already-open models may need a restart.",
    ),
    "portrait_max_tokens": _field("llm_ingest", "Portrait max tokens", "number"),
    "server_host": _field(
        "server", "Server host", "text",
        help="Persisted immediately but requires restarting serve-gui to rebind.",
    ),
    "server_port": _field(
        "server", "Server port", "number",
        help="Persisted immediately but requires restarting serve-gui to rebind.",
    ),
    "language_checker_engine": _field("language", "Language checker engine", "text"),
    "language_checker_model_path": _field("language", "Language checker model path", "text"),
    "language_checker_threshold": _field("language", "Language checker threshold", "number"),
    "language_checker_min_letters": _field("language", "Language checker min letters", "number"),
    "language_translation_model_1": _field(
        "language", "Translation model 1 path", "text",
        help="Existing MarianMT model directory (empty OK). A file path is invalid.",
    ),
    "language_translation_source_1": _field(
        "language", "Translation source language 1", "text",
        help="ISO 639-1 code (e.g. da).",
    ),
    "language_translation_model_2": _field(
        "language", "Translation model 2 path", "text",
        help="Existing MarianMT model directory (empty OK). A file path is invalid.",
    ),
    "language_translation_source_2": _field("language", "Translation source language 2", "text"),
    "language_translation_model_3": _field(
        "language", "Translation model 3 path", "text",
        help="Existing MarianMT model directory (empty OK). A file path is invalid.",
    ),
    "language_translation_source_3": _field("language", "Translation source language 3", "text"),
    "skill_learning_max_positions": _field("skills", "Skill learning max positions", "number"),
    "skill_learning_min_occurrences": _field("skills", "Skill learning min occurrences", "number"),
    "skill_learning_max_new_patterns": _field("skills", "Skill learning max new patterns", "number"),
    "skill_learning_applied_weight": _field(
        "skills", "Skill learning applied weight", "number",
        help="Per-position weight for applied jobs in Learned scoring (default 3; relevant is always 1).",
    ),
    "skill_learning_score_cap": _field(
        "skills", "Skill learning score cap", "number",
        help="Max Learned score (occurrences/weight) after each learning pass. 0 disables the cap.",
    ),
    "skill_new_confidence_threshold": _field("skills", "New skill confidence threshold", "number"),
    "skill_bigram_threshold_margin": _field(
        "skills", "Bigram toxicity threshold margin", "number",
        help="Operator-tunable margin for sync threshold calibration.",
    ),
    "skill_bad_ngram_weight_cap": _field(
        "skills", "Bad-cloud ngram weight cap", "number",
        help="Max weight per bad-cloud ngram (default 3). Set 0 to disable the cap.",
    ),
    "skill_recalibrate_on_block": _field(
        "skills", "Recalibrate threshold on block", "checkbox",
        help="When enabled, block/batch-block immediately recalibrates skill_bigram_toxicity_threshold (default: wait for sync).",
    ),
    "user_skills": _field(
        "skills", "User skills", "list_str", help="One skill name per line.",
    ),
    "unwanted_skills": _field(
        "skills", "Unwanted skills", "list_str",
        help="One skill name per line. Mutually exclusive with Have / Want.",
    ),
    "blocked_skills": _field(
        "skills", "Blocked skills", "list_str",
        help="One skill name per line. Prefer Skills-tab Forgive to undo (decrements cloud weights).",
    ),
    "missing_skills_suggestions": _field("skills", "Missing skills suggestions", "list_str"),
    "known_skill_patterns": _field(
        "skills", "Known skill patterns", "skill_patterns",
        help="Name plus regex pattern rows used for skill matching.",
    ),
    "career_alert_artifacts_dir": _field("career_alert", "Artifacts directory", "text"),
    "career_alert_artifacts_disabled": _field(
        "career_alert", "Disabled artifact ids", "list_str",
        help="One artifact id per line.",
    ),
    "career_alert_synth_enabled": _field(
        "career_alert", "Auto-synthesize artifacts", "checkbox",
    ),
    "career_alert_synth_link_ratio": _field("career_alert", "Synth link ratio", "number"),
    "career_alert_synth_title_ratio": _field("career_alert", "Synth title ratio", "number"),
    "career_alert_synth_max_per_host_day": _field(
        "career_alert",
        "Synth max per host/day",
        "number",
        help="LLM synth attempts per job-board host per UTC day (0 = unlimited).",
    ),
    "itday_portal_sync_enabled": _field(
        "portals",
        "Sync IT-DAY job portal",
        "checkbox",
        help=(
            "When enabled, Sync inbox / serve-gui / process-inbox fetch listings "
            "from https://www.itday.dk/job-portal. Disabling skips fetch; "
            "existing portal jobs stay in the DB."
        ),
    ),
    "state_of_denmark_portal_sync_enabled": _field(
        "portals",
        "Sync State of Denmark job portal",
        "checkbox",
        help=(
            "When enabled, Sync inbox / serve-gui / process-inbox fetch listings "
            "from the State of Denmark membership careers board. Disabling skips "
            "fetch and ingest for that portal; existing portal jobs stay in the DB."
        ),
    ),
    "skill_bigram_toxicity_threshold": _field(
        "auto_written", "Skill bigram toxicity threshold", "number",
        readonly=True,
        help="Auto-written by sync calibration; not editable here.",
    ),
    "bad_cloud_seeded": _field(
        "auto_written", "Bad cloud seeded", "checkbox",
        readonly=True,
        help="One-time migration flag; not editable here.",
    ),
}
