# spejder.config

**Purpose:**
Defines the central configuration schema (`AppConfig`) using Pydantic. It provides type-hinting, validation, and default values for all application settings.

**Landing-page harvest (stores / skill lists; not a README schema table):**
Defaults live in `default_profile.json`; runtime merges `profile.json` over them. Skill lists: `user_skills`, `missing_skills_suggestions`, `unwanted_skills` (**Pass**), `blocked_skills` (hide + teach). Auto-written: `skill_bigram_toxicity_threshold`, `bad_cloud_seeded`. Store / Role / Detail table: [`db.md`](db.md).

**API:**
- `AppConfig`: Pydantic BaseModel containing properties like `include_keywords`, `n_ctx`, `server_port`, etc.
- `AppConfig.load(profile_path)`
- `AppConfig.save(profile_path)`
- `SKILL_BIGRAM_THRESHOLD_MARGIN_DEFAULT` (`0.5`) — default margin for auto threshold calibration
- `_drop_legacy_antipattern_fields(data)` — on profile load, removes deprecated antipattern keys from older `profile.json` files

**Context:**
Replaces the old dictionary-based profile system (`FALLBACK_DEFAULT_PROFILE`). All modules now pass around the formalized `AppConfig` object rather than a dictionary, eliminating `profile.get(...)` calls throughout the codebase.

**Language / translation profile fields:**
- `language_checker_model_path` — FastText lid model file (shared for Danish and Ukrainian detection). Profile live validity: empty or existing file (`optional_existing_file`); no suffix tighten. Open-as-model is use-time.
- `default_model` — LLM weights file. Profile live validity: empty or existing file (`optional_existing_file`); no suffix tighten. Open-as-model is use-time.
- `language_translation_model_1/2/3` — MarianMT model directories for non-English source languages. Profile live validity: empty or existing directory (`optional_existing_directory`); a file at the path is invalid. Usable model contents are a use-time / init concern ([ADR-0011](docs/adr/0011-profile-path-validity-ownership-and-cues.md)).
- `language_translation_source_1/2/3` — FastText ISO 639-1 source language codes paired with each model slot (e.g. `da`, `uk`, `fr`)
- Legacy `translation_model_path`, `danish_translation_model_path`, and `ukrainian_translation_model_path` migrate into slots 1–2 on load (Danish → slot 1, Ukrainian → slot 2; Ukrainian-only legacy profiles therefore use slot 2)

**Skill extraction profile fields:**
- `skill_new_confidence_threshold` — minimum LLM confidence for novel skill candidates (default `0.9`); quality/evidence checks in `filtering._is_candidate_strong` still apply
- `skill_learning_applied_weight` — per-position weight for applied jobs in Learned scoring (default `3`; relevant is always `1`)
- `skill_learning_score_cap` — optional max Learned score written on each learning pass (default `0` = disabled). Bounds outliers/UI without changing the set-from-evidence model
- `skill_bigram_toxicity_threshold` — last sync-computed toxicity cutoff (auto-written cache for extraction between syncs; not a hand-edit knob). GUI sync and `process-inbox` overwrite it via `recalibrate_and_store_threshold` in shared `run_skill_hygiene_stages`. Also written immediately on block when `skill_recalibrate_on_block` is true.
- `skill_bigram_threshold_margin` — operator-tunable margin for the p95 good / p50 bad formula (default `0.5`)
- `skill_bad_ngram_weight_cap` — max weight per bad-cloud ngram on ingest (default `3`; `<= 0` = uncapped). Softens ghost toxicity from heavy compound-phrase blocking.
- `skill_recalibrate_on_block` — when true, block/batch-block calls `recalibrate_and_store_threshold` immediately (default false; sync hygiene remains the normal writer)
- `bad_cloud_seeded` — one-time migration flag; when false, shared skill hygiene seeds `bad_ngram_weights` from existing `blocked_skills`
- No per-job skill count cap; extraction returns all skills that pass filters
- `skill_new_max_per_job` — **removed**; ignored if still present in an old `profile.json` (dropped on next profile save)
- Legacy `skill_extraction_antipatterns` and `skill_antipattern_*` keys are dropped on load

**Portrait profile fields:**
- `default_cv_path` — CV **file** for portrait / Self-introduction / Skills sync-from-CV (default `./CV`); empty OK; a directory is invalid (no folder merge corpus) ([ADR-0011](docs/adr/0011-profile-path-validity-ownership-and-cues.md)). Plain-text reading is unchanged. A `.pdf` at this location supplies the same CV corpus slice via its extractable text layer ([ADR-0006](docs/adr/0006-self-introduction-and-reflection.md) S8).
- `default_portrait_path` — committed portrait text file (default `./portrait.txt`)
- `portrait_max_tokens` — LLM output budget for portrait regeneration (default `1200`)

**Scoring profile fields:**
- `include_keywords` / `exclude_keywords` — operator-edited keyword lists used by `score_relevance`
- `learned_include_keywords` / `learned_exclude_keywords` — auto-written by profile keyword learning (sync / `process-inbox`); kept separate on disk. `config.load_profile` does not merge them into include/exclude; `score_relevance` merges at score time so scoring uses both without baking learned terms into the saved include/exclude lists
- `easy_apply_bonus` — extra relevance for LinkedIn Easy Apply (default `0.75`; `0` disables)
- `applied_company_bonus` — extra relevance for jobs whose company alias key is in `get_promoted_company_keys` (catalog companies with the Promote bit; default `0.75`; `0` disables; no score badge; Promote checkbox is the control)
- `skill_unwanted_penalty` — extra relevance subtracted per extracted job skill whose key is in `unwanted_skills` (default `1.2`; `0` disables). Independent of the `user_skills` match/missing gate.
- `report_max_relevant_positions` / `report_max_not_relevant_positions` — max **non-hidden** cards on Relevant / Not relevant report panels (defaults `7` / `42`). Soft-hidden cards encountered in the triage walk before the L-th non-hidden are included as extras and do not consume L. Legacy `report_max_positions` migrates into both fields on load.

**Skill list profile fields:**
- `user_skills` — skills you have (scoring match bonus)
- `missing_skills_suggestions` — want-to-learn list
- `unwanted_skills` — Skills tab **Pass**; missing key in old `profile.json` = empty list. Mutually exclusive with Have/Want (unwanted wins on load/save). Not `blocked_skills`: these stay extractable so the penalty can fire.
- `blocked_skills` — hide/filter extraction; not the same as **Pass**
- Sanitizer `_skill_list_key` is an alias of `spejder.db.utils._normalize_skill_name_key` (strip, lower, collapse whitespace) — not a second implementation. `"foo  bar"` and `"foo bar"` are the same key, so `unwanted_skills=["foo  bar"]` drops `user_skills=["foo bar"]` on load/save.

**Career-alert artifact profile fields:**
- `career_alert_artifacts_dir` — user overlay directory for synthesized/edited JSON artifacts (default `./career_alert_artifacts`)
- `career_alert_artifacts_disabled` — list of artifact ids to skip (default `[]`)
- `career_alert_synth_enabled` — opt-in auto-synthesis on ingest when a file yields zero positions (default `false`)
- `career_alert_synth_link_ratio` — minimum fraction of LLM-proposed links the interpreter must recover (default `0.8`)
- `career_alert_synth_title_ratio` — minimum title-agreement fraction on recovered ∩ proposed links (default `0.8`)
- `career_alert_synth_max_per_host_day` — max LLM synth attempts per job-board host per UTC day (default `3`; `0` = unlimited; heuristic drafts do not count)

**Job portal profile fields:**
- `itday_portal_sync_enabled` — when true (default), Sync inbox / serve-gui / process-inbox fetch and ingest [IT-DAY job portal](https://www.itday.dk/job-portal) listings; when false, portal sync is skipped (existing portal rows are left in place)

**Dashboard Profile editor:**
- Editable: every `AppConfig` field except auto-written ones (see `managers/profile_editor.md`)
- Read-only in the UI (server ignores client values, keeps runtime): `skill_bigram_toxicity_threshold`, `bad_cloud_seeded`
- Save writes the profile file then calls `reload_runtime_profile()` so the live serve-gui object used by Sync/scoring updates without a process restart
- `server_host` / `server_port` (and other startup-bound paths such as inbox/db/report dir) persist immediately but still need a serve-gui restart to rebind or re-open those resources

**Dependencies:**
- `pydantic`, `json`, `os`, `spejder.db.utils` (`_normalize_skill_name_key` only; db does not import config). `AppConfig` → `db.utils` no longer executes the queries/mutations/skills facade (`db/__init__.py` is lazy).
