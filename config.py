"""Configuration loader."""
import json
import os
from typing import Optional

from pydantic import BaseModel, Field, model_validator

from spejder.db.utils import _normalize_skill_name_key

DEFAULT_PROFILE_FILE = "default_profile.json"
SKILL_BIGRAM_THRESHOLD_MARGIN_DEFAULT = 0.5
SKILL_BAD_NGRAM_WEIGHT_CAP_DEFAULT = 3

_LEGACY_ANTIPATTERN_KEYS = (
    "skill_extraction_antipatterns",
    "skill_antipattern_synthesis_count",
    "skill_antipattern_validation_runs",
    "skill_antipattern_prompt_max_items",
    "skill_antipattern_good_skills_count",
)

def _default_profile_file_path() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), DEFAULT_PROFILE_FILE)

class AppConfig(BaseModel):
    include_keywords: list[str] = Field(
        default_factory=lambda: ["python", "backend", "data", "machine learning", "ai", "developer", "engineer", "remote"]
    )
    exclude_keywords: list[str] = Field(
        default_factory=lambda: ["sales", "marketing", "nurse", "driver", "on-site", "onsite", "unpaid"]
    )
    min_score: float = 2.0
    learned_include_keywords: list[str] = Field(default_factory=list)
    learned_exclude_keywords: list[str] = Field(default_factory=list)

    default_inbox: str = "./inbox"
    default_db: str = "./jobs.db"
    default_report_dir: str = "./outbox"
    default_model: str = ""
    language_translation_model_1: str = ""
    language_translation_source_1: str = ""
    language_translation_model_2: str = ""
    language_translation_source_2: str = ""
    language_translation_model_3: str = ""
    language_translation_source_3: str = ""

    language_checker_engine: str = "fasttext"
    language_checker_model_path: str = ""
    language_checker_threshold: float = 0.8
    language_checker_min_letters: int = 4

    max_input_chars: int = 24000
    n_ctx: int = 8192

    server_host: str = "127.0.0.1"
    server_port: int = 8765

    report_max_relevant_positions: int = 7
    report_max_not_relevant_positions: int = 42

    skill_learning_max_positions: int = 180
    skill_learning_min_occurrences: int = 3
    skill_learning_max_new_patterns: int = 20
    skill_learning_applied_weight: int = 3
    # Soft upper bound on reconciled Learned scores (occurrences/weight). 0 = disabled.
    skill_learning_score_cap: int = 0
    skill_match_weight: float = 1.2
    skill_missing_penalty: float = 0.15
    skill_unwanted_penalty: float = 1.2
    easy_apply_bonus: float = 0.75
    applied_company_bonus: float = 0.75
    missing_skills_max_items: int = 25
    skill_new_confidence_threshold: float = 0.9

    default_cv_path: str = "./CV"
    default_portrait_path: str = "./portrait.txt"
    portrait_max_tokens: int = 1200

    career_alert_artifacts_dir: str = "./career_alert_artifacts"
    career_alert_artifacts_disabled: list[str] = Field(default_factory=list)
    career_alert_synth_enabled: bool = False
    career_alert_synth_link_ratio: float = 0.8
    career_alert_synth_title_ratio: float = 0.8
    # Cap LLM synth attempts per job-board host per UTC day (0 = unlimited).
    career_alert_synth_max_per_host_day: int = 3

    itday_portal_sync_enabled: bool = True
    state_of_denmark_portal_sync_enabled: bool = True

    user_skills: list[str] = Field(default_factory=list)
    unwanted_skills: list[str] = Field(default_factory=list)
    blocked_skills: list[str] = Field(default_factory=list)
    skill_bigram_toxicity_threshold: Optional[float] = None
    skill_bigram_threshold_margin: float = SKILL_BIGRAM_THRESHOLD_MARGIN_DEFAULT
    skill_bad_ngram_weight_cap: int = SKILL_BAD_NGRAM_WEIGHT_CAP_DEFAULT
    skill_recalibrate_on_block: bool = False
    bad_cloud_seeded: bool = False

    missing_skills_suggestions: list[str] = Field(default_factory=list)
    known_skill_patterns: list[dict] = Field(default_factory=list)

    @model_validator(mode="after")
    def drop_unwanted_from_have_and_learn(self) -> "AppConfig":
        unwanted_keys = {
            _skill_list_key(item)
            for item in (self.unwanted_skills or [])
            if _skill_list_key(item)
        }
        if not unwanted_keys:
            return self
        self.user_skills = [
            item for item in (self.user_skills or [])
            if _skill_list_key(item) not in unwanted_keys
        ]
        self.missing_skills_suggestions = [
            item for item in (self.missing_skills_suggestions or [])
            if _skill_list_key(item) not in unwanted_keys
        ]
        return self

    @classmethod
    def load(cls, profile_path: Optional[str] = None) -> "AppConfig":
        if profile_path is None:
            profile_path = _default_profile_file_path()

        data = {}
        if os.path.exists(profile_path):
            try:
                with open(profile_path, encoding="utf-8") as f:
                    loaded = json.load(f)
                if isinstance(loaded, dict):
                    data = loaded
            except (OSError, json.JSONDecodeError, ValueError, TypeError):
                pass

        # Backward compatibility for report_max_positions
        if "report_max_positions" in data and "report_max_relevant_positions" not in data:
            data["report_max_relevant_positions"] = data["report_max_positions"]
            data["report_max_not_relevant_positions"] = data["report_max_positions"]

        _migrate_translation_model_fields(data)
        _drop_legacy_antipattern_fields(data)

        return cls(**data)

    def save(self, profile_path: Optional[str] = None) -> None:
        if profile_path is None:
            profile_path = _default_profile_file_path()
        # First on-disk write: full package seed + this action's intentional
        # overlays (ADR-0017). Missing-path load alone must not create a file.
        if not os.path.exists(profile_path):
            payload = _first_write_payload(self)
        else:
            payload = self.model_dump()
        with open(profile_path, "w", encoding="utf-8") as f:
            json.dump(payload, f, indent=2, ensure_ascii=False)

_skill_list_key = _normalize_skill_name_key


def _first_write_payload(config: "AppConfig") -> dict:
    """Build first on-disk profile: full package seed, then intentional overlays.

    Intentional overlays are keys whose current value differs from code field
    defaults (what a missing-path load alone would produce). Keys that still
    match field defaults keep the seed value so a thin defaults-only first
    file is never written (ADR-0017).
    """
    seed_path = _default_profile_file_path()
    base = AppConfig.load(seed_path).model_dump()
    current = config.model_dump()
    defaults = AppConfig().model_dump()
    for key, value in current.items():
        if key not in defaults or value != defaults[key]:
            base[key] = value
    return base


def _drop_legacy_antipattern_fields(data: dict) -> None:
    for key in _LEGACY_ANTIPATTERN_KEYS:
        data.pop(key, None)


def _migrate_translation_model_fields(data: dict) -> None:
    if "translation_model_path" in data:
        if "danish_translation_model_path" not in data:
            data["danish_translation_model_path"] = data["translation_model_path"]
        del data["translation_model_path"]

    legacy_slots = (
        ("danish_translation_model_path", "language_translation_model_1", "language_translation_source_1", "da"),
        ("ukrainian_translation_model_path", "language_translation_model_2", "language_translation_source_2", "uk"),
    )
    for legacy_path_key, model_key, source_key, default_source in legacy_slots:
        legacy_path = str(data.get(legacy_path_key, "") or "").strip()
        if legacy_path and not str(data.get(model_key, "") or "").strip():
            data[model_key] = legacy_path
            if not str(data.get(source_key, "") or "").strip():
                data[source_key] = default_source
        data.pop(legacy_path_key, None)


def load_profile(profile_path: Optional[str] = None) -> AppConfig:
    return AppConfig.load(profile_path)

def save_profile(config: AppConfig, profile_path: Optional[str] = None) -> None:
    config.save(profile_path)
