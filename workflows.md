# spejder.workflows

**Purpose:**
Core orchestration for CLI commands, GUI background sync, and heavy multi-step pipelines.

**High-level orchestrators** (via `workflows/__init__.py`):
- `process_inbox` — `inbox_workflow.py`
- `serve_gui` — `gui.py`
- `run_inbox_sync` — `gui_sync.py`
- `report_links`, `render_html` — `report_workflow.py`
- `dedupe_jobs` — `deduplication.py`
- `refresh_descriptions` — `enrichment.py`
- `summarize_file`, `summarize_folder` — `summarization.py`
- `init_profile` — `profile.py`
- `list_career_alert_artifacts`, `disable_career_alert_artifact`, `enable_career_alert_artifact`, `promote_career_alert_artifact` — `career_alert_artifacts.py`

**Submodules:**

| Module | Role |
|--------|------|
| `dashboard.py` | Rebuild queue worker + skills-loop helper (missing skills or empty place; [ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)); re-exports record builders |
| `dashboard_records.py` | Row → dashboard dict + Hidden / Edited-today loaders |
| `gui.py` | GUI/server thread orchestration |
| `gui_sync.py` | Background inbox sync pipeline (portal → ingest → enrichment → shared skill hygiene → profile keyword learning → empty-company prune → empty-place prune); append-only sync event log via `sync_log.py` |
| `sync_log.py` | Append-only `{report_dir}/sync.log` writer for GUI sync and `process-inbox`; mirrors events to stdout as `sync …` |
| `skill_hygiene.py` | Shared skill hygiene stages for GUI sync and `process-inbox`: `run_skill_hygiene_stages` (blocked DB cleanup → stale low-share cleanup → bad-cloud seed/recalibrate) plus `run_stale_skill_cleanup` |
| `profile_learning.py` | Shared post-hygiene profile keyword learning: `run_profile_keyword_learning` (stage `profile_learning`, wraps `update_profile_from_db_signals`, dirty split: `keywords_changed` / `suggestions_changed`) |
| `portal_sync.py` | External job portal sync (IT-DAY; State of Denmark membership board per [ADR-0016](docs/adr/0016-state-of-denmark-membership-portal.md)); gated by profile portal flags |
| `ingest_utils.py` | Per-file ingest stats + inbox file cleanup |
| `inbox_report.py` | Inbox relevant-job summaries + HTML dashboard write |
| `job_enrichment.py` | Facade re-exporting job enrichment helpers |
| `job_translation.py` | Ingest entry translation factory |
| `job_text_enrichment.py` | Raw-text enrichment (title, optional summary, page context); skill path drops summary and prefers substantial page scrape; stated-then-alias place resolution ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)) |
| `stated_place.py` | Stated page labels, then whole-alias fallback, then `unknown`; leftover blank follows empty; skills loop does not retry stored `unknown`; job place edit compares existing catalog aliases and shows names without GET harvest ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)) |
| `job_skills_place.py` | Skills-loop cache skip: empty stored place is not a cache skip ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)) |
| `job_descriptions.py` | LLM description generation + quality heuristics |
| `job_skills_materialize.py` | Skill extraction materialization batches (optional rematerialize coordinator drain). Skills loop runs when skills are missing or place is empty; leftover blank and new empty follow the same find-place path; `unknown` is not a retry trigger; rescore after that pass ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)) |
| `skills_rematerialize.py` | Post-clean-skills rematerialize coordinator: append to active batch or dedicated worker |
| `progress_eta.py` | Rolling sample ETA + skills/descriptions/ingest stage lines (base sentence, optional minutes left; ingest uses `{db}.ingest_eta.json`, `kind == "position"`) |
| `job_easy_apply.py` | LinkedIn easy-apply detection |
| `report_workflow.py` | CLI link reports + JSONL HTML export |
| `company_catalog.py` | Company catalog merge / rename / delete / batch-delete orchestration (`merge_companies` always calls `merge_duplicate_positions` after the identity txn; `delete_companies` is one-txn) plus shared late-sync `run_empty_company_prune` (stage `empty_companies`) |
| `place_catalog.py` | Place catalog Stop-promote / Avoid dialog / merge / rename / delete / unused prune ([ADR-0015](docs/adr/0015-places-catalog-like-companies.md); see [`place_catalog.md`](workflows/place_catalog.md)) |
| `deduplication.py` | Position merge wrapper: title + company + Places catalog identity; skip empty or `unknown`; run again after the skills and place pass ([ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md)) |
| `enrichment.py` | `refresh-descriptions` command |
| `text_prepend.py` | Summary validity checks + title/summary raw-text prepend (title skip on presence, not only exact `Title:` prefix) |
| `formatting.py` | Dashboard title HTML line rendering |
| `llm_utils.py` | CLI LLM init helpers |
| `summarization.py` | File/folder summarization commands |
| `user_portrait.py` | User portrait context, LLM generation, diff, file I/O |
| `bootstrap_blocks.py` (+ `_store` / `_prepare`) | Self-introduction / Reflection ([ADR-0006](docs/adr/0006-self-introduction-and-reflection.md); [ADR-0007](docs/adr/0007-self-introduction-no-filler-hard-fail-vs-slice-skip.md) SI no filler / hard-fail vs slice-skip / context-fit hard-bound·mine·drop accents + hard-fail cues; [ADR-0008](docs/adr/0008-reflection-no-invented-bucket-hard-fail-vs-slice-skip.md) Reflection no invented bucket / hard-fail vs slice-skip) and remaining voice ([ADR-0003](docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md)) bootstrap blocks — see [bootstrap_blocks.md](workflows/bootstrap_blocks.md) |
| `career_alert_artifacts.py` | CLI list/disable/enable/promote for career-alert format artifacts |

**Context:**
`cli.py` is a thin argparse layer delegating here. Workflows are callable from tests and `spejder.server` without going through the CLI.

**Dashboard rebuild:** `DashboardRebuildQueue` (`workflows/dashboard.py`) loads Relevant / Not relevant via `get_jobs_by_category_triage_window` (L = max non-hidden; soft-hidden in the score-order walk are extras) and badge totals via `get_jobs_count_by_category(..., exclude_hidden=False)` so soft-hidden count in **N**; three applied-stage query subsets — `get_applied_jobs`, `get_interview_jobs`, and `get_stopped_interview_jobs` (including soft-hidden) — plus Edited today via `build_viewed_today_dashboard_records` (includes soft-hidden). Helpers live in `dashboard_records.py`, imported via `dashboard.py`. Inbox report writes (`write_inbox_dashboard_report`) and enrichment report writes (`enrichment.py` after `refresh-descriptions`) use the same triage-window panel fetch + uncapped **N** counts; broader skill/description materialize stays upstream of those writers.

**GUI background sync** (`run_inbox_sync` in `gui_sync.py`):
0. Sync IT-DAY job portal (when `itday_portal_sync_enabled`); State of Denmark membership portal sync rides the same portal → ingest path ([ADR-0016](docs/adr/0016-state-of-denmark-membership-portal.md))
0b. Post-portal position merge when `inserted_new > 0` (title + company + Places catalog identity; skip empty or `unknown`; [ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md); overlaps with existing LinkedIn/Jobindex drop before inbox ingest)
1. Ingest inbox (or backfill missing descriptions)
2. Delete processed inbox files
3. Position merge post-ingest (title + company + Places catalog identity; skip empty or `unknown`; [ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md))
3b. Gated post-ingest dashboard refresh when new portal/inbox inserts and GUI `after_ingest_dashboard_refresh` is set (queue+wait rebuild, bump `reload_generation` only when the mid-wait succeeds); mid-sync path is GUI `InboxSyncRunner` / `run_inbox_sync` only — CLI `process_inbox` is a separate pipeline and never runs it
4. Skill materialization for missing skills or empty place ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)); rescore after that pass; position merge again after the skills and place pass ([ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md)); dashboard rebuild when `skills_updated > 0`
5. Description generation (+ rebuild when updated)
6. Skill-pattern learning (+ rebuild when new patterns)
7–8. Shared skill hygiene (`run_skill_hygiene_stages` in `skill_hygiene.py`) — same contract as `process-inbox`:
   - 7. Blocked-skills DB cleanup + rescore (+ rebuild when DB changed)
   - 7b. Stale low-share skill cleanup + rescore (+ rebuild)
   - 8. Bad cloud seed / threshold recalibration
   - Profile save/reload once when `profile_dirty` (stale prune and/or cloud/threshold change)
9. Profile keyword learning (`run_profile_keyword_learning` in `profile_learning.py`) — stage `profile_learning`; always reload runtime profile after write; `rescore_active_jobs` when `keywords_changed`; dashboard rebuild when `profile_changed` (keywords or suggestions)
10. Empty-company prune (`run_empty_company_prune` in `company_catalog.py`) — stage `empty_companies`; full-catalog prune after profile learning; dashboard rebuild when any ids pruned
10b. Empty-place prune (`run_empty_place_prune` in `place_catalog.py`) — stage `empty_places`; same cadence as companies; dashboard rebuild when any ids pruned ([ADR-0015](docs/adr/0015-places-catalog-like-companies.md))
