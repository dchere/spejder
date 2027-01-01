# spejder.workflows.inbox_workflow

**Purpose:**
Coordinates the ingestion of new job postings from the inbox folder, matching jobs against the database and profile.

**Landing-page harvest:**
`process-inbox` is the CLI ingest path. Inbox is `.eml` only; successful ingest deletes the file; unusable parses go to `{report_dir}/parse_quarantine` (see `ingest_utils.md`). Optional IT-DAY and State of Denmark portal sync, then dashboard write. Relative paths follow Layout A/B and `SPEJDER_WORKSPACE` in `core.md`.

**API:**
- `process_inbox`

**Related modules:**
- `spejder.workflows.ingest_utils` — per-file ingest stats + inbox file cleanup
- `spejder.workflows.inbox_report` — relevant-job LLM summaries + HTML dashboard write
- `spejder.workflows.skill_hygiene` — shared `run_skill_hygiene_stages` (blocked → stale → bad cloud) after pattern learning
- `spejder.workflows.profile_learning` — shared `run_profile_keyword_learning` after hygiene (stage `profile_learning`)
- `spejder.workflows.company_catalog` — shared `run_empty_company_prune` after profile learning (stage `empty_companies`)
- `spejder.workflows.place_catalog` — shared `run_empty_place_prune` after empty-company prune (stage `empty_places`; [ADR-0015](../docs/adr/0015-places-catalog-like-companies.md))
- `spejder.workflows.sync_log` — append-only `{report_dir}/sync.log` (source=`process_inbox`)

**Sync log:**
Opens `SyncRunLog` at `default_sync_log_path(report_dir)` for the run (default `echo_stdout=True`, so the CLI mirrors each event as `sync …`). Wraps overlapping stages with the same ids as GUI sync (`portal`, `portal_dedupe`, `ingest`, `cleanup`, `descriptions`, `skills`, `patterns`, `blocked_skills`, `stale_skills`, `bad_cloud`, `profile_learning`, `empty_companies`) and passes progress callbacks into ingest / descriptions / materialize / pattern learning. Ingest progress uses **job** counts with `total=0` (no pct) plus `files=` via `should_emit_ingest_progress` / `IngestProgressTracker` (ticks on `inserted_new` change, every 25 processed jobs, ETA clear to `None` with unchanged counts — advances the tracker so `needs_final` is not a duplicate — and a final line when needed). When docs are present, ingest also passes `eta_store_path` so progress may include per-position `eta=` / `eta_s=` (sidecar `{db_path}.ingest_eta.json`, `kind == "position"`; remaining = upsertable strong positions left after extract/synth; empty docs skip ETA; legacy `kind == "file"` ignored). Materialize / pattern learning / descriptions use `progress_label=""` / `progress=False` when `on_progress` is wired (stage/progress events cover cadence). Skills `checked`/`total` count jobs that will run materialize (cache skips excluded); descriptions `checked`/`total` count selected generation rows. Progress may include `eta=` / `eta_s=` when a slow-work estimate exists (minutes left from the sample rate). Sidecars: `{db_path}.skills_eta.json` / `.descriptions_eta.json` (`kind == "slow"`), `{db_path}.ingest_eta.json` (`kind == "position"`); old `{total_seconds, count}` aggregates are ignored. Does **not** invent `dedupe` (post-ingest) when the CLI pipeline omits that step. Early empty return logs `pipeline_end status=skipped`; success/failure use `pipeline_end` + `run_end`. Kept non-event prints: empty-inbox notice, ingest/cleanup/description/pattern/hygiene/profile-learning/empty-company-prune summaries, final rollups, hard failures.

**Ingest flow (ordered):**
0. Sync IT-DAY job portal (`sync_itday_portal(..., enabled=profile.itday_portal_sync_enabled)`) — after `ensure_db` / entry transform; LLM is not required for fetch; skipped when the profile flag is false. Then State of Denmark (`sync_state_of_denmark_portal(..., enabled=profile.state_of_denmark_portal_sync_enabled, membership_auth=runtime_membership_auth())`, [ADR-0016](../docs/adr/0016-state-of-denmark-membership-portal.md); default wait `SOD_LOGIN_WAIT_SECONDS`; override with `SPEJDER_SOD_LOGIN_WAIT_SECONDS`, including intentional `0`)
0b. When combined portal `inserted_new > 0` (IT-DAY + State of Denmark), run position merge (`run_cross_source_dedupe`; title + company + Places catalog identity; skip empty or `unknown`; [ADR-0019](../docs/adr/0019-position-merge-title-company-place-identity.md)) so portal duplicates of existing LinkedIn/Jobindex rows merge before inbox ingest
1. Ingest docs + inbox cleanup (docs may be empty when continuing for portal/backfill)
2. Generate missing descriptions (triage SELECT + live mid-batch scope re-check before page/LLM)
3. Materialize skills when skills are missing or place is empty (+ live mid-batch scope re-check; leftover blank and new empty same find-place path; `unknown` not retried; rescore after that pass; [ADR-0018](../docs/adr/0018-stated-place-detection-and-edit.md)); then position merge again ([ADR-0019](../docs/adr/0019-position-merge-title-company-place-identity.md))
3b. Learn skill patterns from applied/relevant positions
3c. Shared skill hygiene (`run_skill_hygiene_stages`): same contract as GUI sync — blocked DB cleanup + rescore → stale low-share cleanup + rescore → bad-cloud seed + threshold recalibrate; stages `blocked_skills` / `stale_skills` / `bad_cloud`; `save_profile` when `profile_dirty` (no dashboard queue)
3d. Shared profile keyword learning (`run_profile_keyword_learning`): stage `profile_learning`; wraps `update_profile_from_db_signals` (learned keywords / missing skills); prints `Profile learning: labeled=…`
3e. Shared empty-company prune (`run_empty_company_prune`): stage `empty_companies`; full-catalog prune; prints `process-inbox: pruned empty companies (count=N)` (no dashboard rebuild)
3f. Shared empty-place prune (`run_empty_place_prune`): stage `empty_places`; full-catalog prune; prints `process-inbox: pruned empty places (count=N)` (no dashboard rebuild)
4. Summarize relevant jobs + write inbox report

Portal sync runs (when enabled) even when the inbox is empty. Early return only when the inbox is empty, **combined** portal `inserted_new` is zero, **and** there are no triage-scope missing descriptions (`get_jobs_for_description_triage(..., limit=1)` — same helper as ingest description generation). Viewed non-pipeline empty-description rows do not keep the pipeline alive; Hidden empty-description rows do. If either portal inserted rows (or triage-scope descriptions are missing), the enrichment/report pipeline continues and still requires a model (`SystemExit` without one — existing constraint). When `state_of_denmark_portal_sync_enabled` is false, that portal is neither fetched nor ingested.

Scoring is change-driven: jobs are scored when skills are first materialized or change, not via a full-DB `apply_relevance` pass on each run.

**GUI-only mid-sync dashboard refresh:** Mid-sync dashboard rebuild / `reload_generation` / browser reload exists only on GUI `InboxSyncRunner` / `run_inbox_sync` when `after_ingest_dashboard_refresh` is set. CLI `process_inbox` is a separate pipeline and never runs that path — see `gui_sync.md`.

**Ingest translation flow:**
- Ingest now builds `entry_transform` through `spejder.workflows.job_enrichment.make_translate_job_entry_for_storage`.
- `process_inbox` owns invocation-scoped `text_translation_cache` and `title_translation_cache` and passes both into the shared factory before `ingest_docs_to_db`.
- `ingest_docs_to_db` receives `runtime_profile=profile` and `llm=` (created before ingest so synth can reuse the same LocalLLM). When `career_alert_synth_enabled` and a file yields **no strong** positions (zero extracts **or** all rows fail the extract quality gate), synthesis may persist an overlay artifact and re-extract before upsert (format-drift second pass disables stale overlays; LLM calls capped per host/day). Only strong rows are upserted. Delete-on-`found>0` still applies to strong counts; unparsed files (`found=0`) are moved to `{report_dir}/parse_quarantine` with a JSON sidecar (not left to re-walk forever). Non-ok per-file outcomes are written to `sync.log` as `event=parse_file` via `log_ingest_parse_outcomes` (includes `artifact_ids` when recipes matched).

**Context:**
Extracted from `inbox_parser` to place workflow logic into the proper module group.
