# spejder.managers.profile_editor

Accepted scenarios: [ADR-0011](../docs/adr/0011-profile-path-validity-ownership-and-cues.md) (Profile owns path validity, invalid-only cues, Save path gate, startup Profile land, CV readiness for Skills sync-from-CV).

**Purpose:**
Dashboard Profile panel: field metadata for every `AppConfig` field, GET payload shaping, and validated save with live runtime reload. Path-validity checks and readiness flags for path fields live here so other panels query flags only.

**Modules:**
- `profile_editor_fields.py` — `PROFILE_FIELD_META`, `GROUP_ORDER` / `GROUP_TITLES` (includes `portals` / "Job portals" with `itday_portal_sync_enabled` and `state_of_denmark_portal_sync_enabled` checkboxes; career-alert group includes `career_alert_synth_max_per_host_day`), `READONLY_FIELDS` (`skill_bigram_toxicity_threshold`, `bad_cloud_seeded`); editable skill lists include `unwanted_skills` (`list_str`) and scoring weight `skill_unwanted_penalty` (`number`); bad-cloud knobs `skill_bad_ngram_weight_cap` and `skill_recalibrate_on_block`; `report_max_relevant_positions` / `report_max_not_relevant_positions` help text clarify L = max **non-hidden** report cards (soft-hidden in the triage walk are extras)
- `profile_editor.py` — `build_profile_get_response`, `merge_profile_updates`, `save_profile_updates`, `validation_errors_by_field`; import-time `assert_field_meta_complete()` ensures `set(PROFILE_FIELD_META) == set(AppConfig.model_fields)`

**Path validity (ADR-0011):**
- `check_profile_path_fields` / `profile_save_chrome` / `profile_session_startup` / `profile_path_readiness` / `profile_cv_for_use` / `skills_sync_from_cv_chrome` — Profile-owned seams after Spejder path resolve; invalid-only cues; Save disabled when dirty is false **or** path problems exist; startup `open_profile_first` when path problems exist
- Live path rules (`PATH_FIELD_RULES` / `check_resolved_path_rule`): `default_model` and `language_checker_model_path` are `optional_existing_file` (empty OK; non-empty must be an existing file; directory invalid; no filename-suffix tighten). `language_translation_model_1/2/3` are `optional_existing_directory` (empty OK; non-empty must be an existing directory; file at path invalid). Whether a file opens as a model, or a folder’s contents are a usable MarianMT model, stays a use-time / init concern — not live validity.
- `GET /api/profile` includes `path_validity`, `path_readiness`, `session_startup`, `save_chrome`, `skills_sync_from_cv`
- `POST /api/profile/check-paths` — live leave/change re-check with optional draft `values` + `dirty`
- `save_profile_updates` hard-blocks persist via `ProfilePathValidityError` when the merged profile still has path problems (known-bad paths are not written)

**Save semantics:**
- Client POSTs **only dirty keys** (fields that differ from the last loaded/saved snapshot; readonly fields omitted). Server merges those keys into the live `runtime_profile` so Sync/Skills updates to other fields are not overwritten by a stale full-form snapshot. Empty skill-pattern rows (Add pattern with no name/pattern) are not dirty; pattern compare uses `{name, pattern}` only. Save stays disabled while the payload is empty **or** while path-validity problems exist (UI chrome + server hard gate).
- Reject unknown keys (400)
- Ignore client values for readonly fields; retain current runtime values
- Validate via `AppConfig.model_validate`
- Ordering: merge → path-validity hard gate → write `profile_path` → `reload_runtime_profile()` so Sync/scoring see live values. If write succeeds and reload fails, disk is ahead of memory until the next successful reload. `OSError` on write/reload surfaces as HTTP 500 `{ ok: false, error: "failed to write profile" }`. Path-validity block → 400 with field `errors`.
- Editable vs readonly: all other AppConfig fields are editable in the UI and accepted on save
- Score-affecting edits (`min_score`, keywords, skill weights, `unwanted_skills`, `skill_unwanted_penalty`, etc.) apply to **future** scoring immediately after reload; existing DB scores/`relevant` flags stay until Sync / Regenerate report / CLI rescore (not auto-triggered on Profile save). Skills-tab toggles that change have/unwanted lists rescore active jobs via their APIs; Profile save does not.

**Known MVP limits:**
- No profile-file lock. Partial HTTP merge avoids full-form overwrite, but concurrent writers (Profile save, Skills APIs, Sync persist/reload) still last-write-win on the whole `profile.json`. Same-field races remain.
- `AppConfig.load` swallows read/parse errors (`OSError`, `JSONDecodeError`, …) and continues with defaults. Profile save reloads after write; a corrupt/unreadable file can silently reset runtime to defaults. Follow-up: surface load failures (do not treat as in-scope for the editor MVP).

**Manual UI checks (before commit; no Playwright):**
1. Open Profile, change `min_score`, Save — status Saved; reload Profile and confirm the value.
2. Change a field, then also toggle a skill on Skills (or run Sync) before Save — the unposted sibling should still be present after Profile save.
3. Click **Add pattern** without filling name/pattern — Save stays disabled, no Unsaved edits.
4. Fill a pattern then clear it — dirty clears; fill `{name, pattern}` — Save enables.
5. Invalid number → 400 with field error and Unsaved edits restored; Save still enabled.

**Context:**
Used by `GET /api/profile` and `POST /api/profile/save` in `spejder.server` (`routers/profile.py`). Does not own a second skills store; skills lists remain on `AppConfig`.
