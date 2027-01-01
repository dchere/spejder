# spejder.config

**Purpose:**
Central configuration schema (`AppConfig`) via Pydantic: type hints, validation, defaults.

**Operator profile seed and field defaults** ([ADR-0017](docs/adr/0017-operator-profile-full-seed-and-field-defaults.md)):
- **Full package seed** (`default_profile.json`) — operator starting template. Keep-current: seed keys must match the `AppConfig` starting-template schema (every expected key present; no stale keys). This companion note owns documenting that duty.
- **Code field defaults** — safety net for **missing keys on an existing** profile only. Ordinary load fills gaps from field defaults for runtime; it does **not** re-merge from the seed and does not rewrite the on-disk file.
- **First write** — any persist/save that creates the operator profile for the first time writes the full seed, then applies that action’s intentional overlays (values that differ from code field defaults; keys that still match field defaults keep the seed). Load with no file may use the seed in memory (via runtime load) and must not create a file. Report HTML alone does not create a profile. Places are database-owned, not in the seed.

**Landing-page harvest (stores / skill lists; not a README schema table):**
Skill lists: `user_skills`, `missing_skills_suggestions`, `unwanted_skills` (**Pass**), `blocked_skills` (hide + teach). Auto-written: `skill_bigram_toxicity_threshold`, `bad_cloud_seeded`. Store / Role / Detail table: [`db.md`](db.md).

**API:**
- `AppConfig` — fields such as `include_keywords`, `n_ctx`, `server_port`, …
- `AppConfig.load(profile_path)` / `AppConfig.save(profile_path)` — first create on save uses full seed + overlays
- `SKILL_BIGRAM_THRESHOLD_MARGIN_DEFAULT` (`0.5`)
- `_drop_legacy_antipattern_fields(data)` — strips deprecated antipattern keys on load

**Context:**
Replaces dictionary profiles. Modules pass `AppConfig`, not `profile.get(...)`.

**Path validity** ([ADR-0011](docs/adr/0011-profile-path-validity-ownership-and-cues.md)):
- `language_checker_model_path`, `default_model` — empty or existing file (`optional_existing_file`); open-as-model is use-time.
- `language_translation_model_1/2/3` — empty or existing directory; a file path is invalid. Usable contents are use-time / init.
- `language_translation_source_1/2/3` — FastText ISO codes paired with each slot.
- Legacy `translation_model_path` / `danish_*` / `ukrainian_*` migrate into slots 1–2 on load.
- `default_cv_path` — CV **file** (default `./CV`); empty OK; a directory is invalid. `.pdf` supplies extractable text ([ADR-0006](docs/adr/0006-self-introduction-and-reflection.md) S8).
- `default_portrait_path` — committed portrait text (default `./portrait.txt`).

**Skill extraction fields:**
- `skill_new_confidence_threshold` (default `0.9`); `skill_learning_applied_weight` (default `3`); `skill_learning_score_cap` (default `0` = off).
- `skill_bigram_toxicity_threshold` — auto-written cache (sync / optional on-block); not a hand-edit knob.
- `skill_bigram_threshold_margin` (default `0.5`); `skill_bad_ngram_weight_cap` (default `3`; `<=0` uncapped).
- `skill_recalibrate_on_block` (default false); `bad_cloud_seeded` — one-time migration flag.
- No per-job skill count cap. `skill_new_max_per_job` removed (ignored if present). Legacy antipattern keys dropped on load.

**Portrait:** `portrait_max_tokens` (default `1200`).

**Scoring:**
- `include_keywords` / `exclude_keywords` — operator-edited; `learned_*` auto-written separately and merged only at score time.
- `easy_apply_bonus` / `applied_company_bonus` (defaults `0.75`; `0` disables).
- `skill_unwanted_penalty` (default `1.2`) per Pass skill on the job.
- `report_max_relevant_positions` / `report_max_not_relevant_positions` — max **non-hidden** R/NR cards (defaults `7` / `42`). Soft-hidden walk extras do not consume L. Legacy `report_max_positions` migrates into both.

**Skill lists:**
- `user_skills` / `missing_skills_suggestions` / `unwanted_skills` (**Pass**, mutually exclusive with Have/Want) / `blocked_skills` (hide — not Pass).
- `_skill_list_key` aliases `db.utils._normalize_skill_name_key` (strip, lower, collapse whitespace).

**Career-alert artifacts:**
- `career_alert_artifacts_dir`, `career_alert_artifacts_disabled`, `career_alert_synth_enabled`, ratio / per-host-day caps — see [`jobs/parsing/artifacts.md`](jobs/parsing/artifacts.md).

**Portals:**
- `itday_portal_sync_enabled` (default true) — Sync / serve-gui / process-inbox fetch IT-DAY listings when true.
- `state_of_denmark_portal_sync_enabled` (default true) — Same gate for the State of Denmark membership board ([ADR-0016](docs/adr/0016-state-of-denmark-membership-portal.md)); when false that portal is neither fetched nor ingested.

**Dashboard Profile editor:**
- Editable: every `AppConfig` field except auto-written ones ([`managers/profile_editor.md`](managers/profile_editor.md)).
- Read-only in UI: `skill_bigram_toxicity_threshold`, `bad_cloud_seeded`.
- Save writes the file then `reload_runtime_profile()`. `server_host` / `server_port` (and inbox/db/report paths) need a serve-gui restart to rebind.

**Dependencies:**
- `pydantic`, `json`, `os`, `spejder.db.utils` (`_normalize_skill_name_key` only). `AppConfig` → `db.utils` does not load the queries facade.
