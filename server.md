# spejder.server

**Purpose:**
Provides an interactive dashboard (web GUI) to review extracted jobs and view their relevance scores.

**Public API:**
- `from spejder.server import create_app, start_server` — package re-exports only these two names (not rescore/LLM symbols).
- `create_app(...)`: FastAPI factory; stores a `ServerRuntime` on `app.state.runtime`. Handlers read that state (via `Depends(get_runtime)`); they do not close over factory kwargs. `get_title_translation_llm` is kept on runtime for signature stability (unused in handlers). `runtime_profile` is an `AppConfig`; the public parameter type stays `dict`. Optional `skills_rematerialize`; when omitted, `create_app` builds a `SkillsRematerializeCoordinator` so clean-skills rematerialize works in tests and standalone app factories.
- `start_server(host, port, app_factory_kwargs, on_bound=None)` — `errno.EADDRINUSE` port probe (`port`…`port+20`), print live URL, then optional `on_bound(host, selected_port)` (after selection/print, before `server.run()`); programmatic `uvicorn.Config` + `uvicorn.Server` (not `uvicorn.run`); wires `runtime.request_shutdown` to a short daemon `threading.Timer` that prints `Shutting down Spejder GUI server.` and sets `server.should_exit = True` so the HTTP 200 can flush first; still imported from `spejder.server`. Optional `on_bound` keeps package re-exports stable.
- **Bound port:** When preferred `server_port` is busy, auto-open and any post-bind URL messaging that should match the live server use the actually bound port (not the requested preferred port).

**Package layout:**

| File | Owns |
|------|------|
| `__init__.py` | Re-export `create_app`, `start_server` only |
| `context.py` | `ServerRuntime` dataclass + `get_runtime` |
| `app.py` | `create_app` (CORS, `include_router` ×7, static mount last) and `start_server` |
| `routers/jobs.py` | `/api/feedback`, `/applied`, `/interview`, `/interview/stopped`, `/interview/feedback`, `/viewed`, `/hidden`, `/job/delete`, `/job/clean-skills` |
| `routers/jobs_applied_extras.py` | `/api/applied/raw-text`, `/api/applied/cover-letter/request`, `/api/applied/cover-letter` |
| `routers/skills.py` | `/api/skill/user\|learn\|unwanted\|sync-from-cv` (profile exclusive-list toggles + CV→`user_skills` sync + `rescore_active_jobs` when the list changed) |
| `routers/skills_block_delete.py` | `/api/skill/block\|delete\|forgive\|block-batch\|delete-batch\|forgive-batch` plus `_normalize_skill_batch`, `_run_skill_block`, `_run_skill_delete`, `_run_skill_forgive`, `_delete_skills_from_db`, `_merge_db_deleted` |
| `routers/companies.py` | `POST /api/company/merge`, `/rename`, `/delete`, `/delete-batch`, `/promote`, `/avoid`; `GET /api/company/promote-status` (catalog ops; promote queues rescore+rebuild; avoid rebuild-only; JSON `{ ok: false, error }` on 400) |
| `routers/ops.py` | `/api/report/rebuild`, `/api/report/status`, `/api/inbox/sync`, `/api/inbox/sync/status`, `POST /api/shutdown`, `GET /company.html` |
| `routers/portrait.py` | `/api/portrait`, `/api/portrait/block`, `/api/portrait/progress-status`, `/api/portrait/save`, `/api/portrait/update`, `/api/portrait/generate` (progress phases + soft ETA [ADR-0010](docs/adr/0010-portrait-bootstrap-generate-progress-phases-and-eta.md); Self-introduction / Reflection [ADR-0006](docs/adr/0006-self-introduction-and-reflection.md); Self-introduction no filler / hard-fail vs slice-skip / context-fit hard-bound·mine·drop accents + hard-fail cues [ADR-0007](docs/adr/0007-self-introduction-no-filler-hard-fail-vs-slice-skip.md); Reflection no invented bucket / hard-fail vs slice-skip [ADR-0008](docs/adr/0008-reflection-no-invented-bucket-hard-fail-vs-slice-skip.md); remaining voice [ADR-0003](docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md)) |
| `routers/profile.py` | `/api/profile`, `/api/profile/save` |

Pydantic request models live at module level on the router that uses them.

**API:**
- `create_app(...)`: FastAPI factory; `get_report_rebuild_idle` callback (default `lambda: True`) drives `idle` on `GET /api/report/status`; optional `request_shutdown` (default `None`) stored on `ServerRuntime` — when unwired, `POST /api/shutdown` returns 503
- `POST /api/interview` — `{ job_id, on_interview }`; requires `applied=1`; clears `interview_stopped` when enabling
- `POST /api/interview/stopped` — `{ job_id, stopped }`; requires `applied=1`; clears `on_interview` when enabling
- `POST /api/interview/feedback` — `{ job_id, feedback }`; requires `applied=1` and `interview_stopped=1`
- `POST /api/applied/cover-letter/request` — `{ job_id, requested }`; requires `applied=1`; blocked after cover letter saved; queues dashboard rebuild
- `POST /api/applied/cover-letter` — `{ job_id, text }`; editable after first save via `update_job_cover_letter_text` (bumps `updated_at` for ADR-0003 day windows); queues dashboard rebuild (no skill rematerialization)
- All interview endpoints queue dashboard rebuild like `/api/applied`
- `POST /api/viewed` with `viewed=false` and `POST /api/feedback` with `signal=not relevant` clear interview fields in DB (same as unapply)
- `POST /api/hidden` — `{ job_id, hidden: bool }` → `set_job_hidden` then `queue_dashboard_rebuild` with reason `"job {id} marked hidden"` / `"job {id} unhidden"`. Soft-hide only: flips `hidden` without clearing viewed/applied/interview/cover/`applied_at`/category. Apply/viewed-true still clear `hidden`
- `POST /api/job/delete` — `{ job_id }`; non-positive `job_id` → 400; missing job → 404; otherwise `delete_jobs` (jobs row and its `job_skills` rows) then `queue_dashboard_rebuild` with reason `"job {id} deleted"`. Does not store the position link; a later ingest that still has that link can insert the position again
- `POST /api/job/clean-skills` — `{ job_id, preserve_viewed?: bool }` (`preserve_viewed` defaults false); non-positive `job_id` → 400; missing job → 404; otherwise `clean_job_skills(..., preserve_viewed=…)` (that job's `job_skills` rows only; does not delete `skill_patterns` or the job) then `queue_dashboard_rebuild` with reason `"job {id} skills cleaned"`, then `runtime.skills_rematerialize.ensure(job_id)` (append to an active skills materialize batch or start a dedicated rematerialize worker — not a full inbox sync; LLM runs on that path with `first_materialize=True` / `rescore=True`). Unless `preserve_viewed`: a viewed job that is not applied, on interview, or stopped gets `viewed=0` only (does not call `set_job_viewed(False)`); applied, interview, and stopped jobs stay viewed; a `relevance_reason` of `manual_feedback=relevant` or `manual_feedback=not relevant` is cleared; `category` and `relevant` stay until the next rescore. When `preserve_viewed` is true, triage state (`viewed` and manual-feedback reason) is left intact and `viewed_cleared` is false. Response `{ ok, job_id, viewed_cleared }`
- `POST /api/skill/user` — after profile persist, drops the skill from `unwanted_skills` when enabling **Have**; runs `rescore_active_jobs` then dashboard rebuild
- `POST /api/skill/learn` — toggling **Want**; when enabling, drops the skill from `unwanted_skills` and runs `rescore_active_jobs` **only if** that drop happened; always rebuilds when the profile changed
- `POST /api/skill/unwanted` — `{ skill, unwanted }`; persist **Pass**; when enabling, drops from `user_skills` and `missing_skills_suggestions`; then `rescore_active_jobs` and dashboard rebuild (mirrors `/api/skill/user`)
- `POST /api/skill/sync-from-cv` — merge CV skills into `user_skills` via `user_sync.sync_user_skills` (`default_cv_path`); requires `default_model`; 503 without model; 409 when sync already running; 400 when CV empty / no skills extracted; then `reload_runtime_profile`, `rescore_active_jobs`, dashboard rebuild; response `{ ok, extracted, total_user_skills, top_extracted, rescored }`
- `POST /api/skill/block` — delegates to shared block runner (`_run_skill_block` with one skill); profile block + `delete_skill_from_db`, `rescore_jobs_if_active` on `affected_job_ids`, dashboard rebuild; response includes `block_info` and `db_deleted`
- `POST /api/skill/delete` — delegates to shared delete runner (`_run_skill_delete` with one skill); profile cleanup + DB delete + rescore + rebuild
- `POST /api/skill/forgive` — `{ skill }`; decrements bad-cloud ngrams for the skill, removes it from `blocked_skills`, dashboard rebuild (does not restore deleted DB rows)
- `POST /api/skill/block-batch` — `{ skills: string[] }`; same `_run_skill_block` path as single block
- `POST /api/skill/delete-batch` — same request shape; same `_run_skill_delete` path as single delete
- `POST /api/skill/forgive-batch` — same request shape; same `_run_skill_forgive` path as single forgive
- `POST /api/applied/raw-text` — `{ job_id, text }`; requires `applied=1` and non-empty `text`; appends `[MANUAL_APPLIED_DESCRIPTION]` block to `raw_text`, clears `job_skills`, rematerializes skills, then rescoring via `materialize_job_skills(..., rescore=True, first_materialize=True)` so keyword-only score updates even when LLM returns no skills. Returns 400 when text empty or job not applied; 500 if save succeeded but the job row cannot be loaded for enrichment (skills cache already cleared in that case).
- `POST /api/report/rebuild` — queues dashboard rebuild (`reason="manual rebuild"`); no DB mutation; used by the report page **Regenerate report** button
- `GET /api/report/status` — `{ ok, idle, last_modified }`; `idle` reflects whether the dashboard rebuild queue is idle (`get_report_rebuild_idle`); `last_modified` is the HTTP-date of `report.html` on disk (empty when missing). Used by tab-switch stale reload logic in `dashboard.html`.
- `POST /api/inbox/sync` — starts a background inbox sync when `trigger_inbox_sync` is wired (`serve-gui`); returns 503 when inbox sync is not configured; returns 409 when a sync is already running
- `GET /api/inbox/sync/status` — `{ running, stage_id, stage_message, status, message, reload_generation }`; `status` is `running`, `complete`, `skipped`, `failed`, or `idle`; `reload_generation` is always present (`0` until the first mid-sync dashboard refresh bump; may bump again at end-of-sync when later stages rebuilt after a successful mid-refresh; monotonic for process life). When sync is not configured, the idle payload still includes `reload_generation: 0`
- `POST /api/shutdown` — schedules exit of **this** serve-gui/uvicorn process only (via `runtime.request_shutdown`); returns `{ ok: true }` after scheduling so the response can flush; **503** `{ ok: false, error: "shutdown not available" }` when `request_shutdown` is `None`. Does not kill other listeners on the host.
- `GET /api/portrait` — `{ ok, text }`; committed portrait from `default_portrait_path`
- `POST /api/company/merge` — `{ company_ids, display_name }`; ≥2 distinct ids; runs `workflows.company_catalog.merge_companies` (always position-dedupes after identity merge); queues dashboard rebuild; **400** when `display_name` alias key is owned outside the merge set
- `POST /api/company/rename` — `{ company_id, display_name }`; updates catalog display + member jobs; queues rebuild; **400** when `display_name` alias key belongs to another company
- `POST /api/company/delete` — `{ company_id }`; deletes catalog + membership jobs; idempotent `{ already_gone: true }` when missing (no rebuild when already gone)
- `POST /api/company/delete-batch` — `{ company_ids: int[] }`; ≥1 positive id after normalize/dedupe else **400**; one-txn `delete_companies`; queues rebuild with reason `"company delete batch"` **iff** `deleted_ids` non-empty (all-gone / soft missing ids → 200, no rebuild)
- `POST /api/company/promote` — `{ company_id, promote: bool }` → `set_company_promote(..., touch=True)`; when flags change, `rescore_active_jobs` then dashboard rebuild; **400** when company missing
- `POST /api/company/avoid` — `{ company_id, avoid: bool, bulk: bool }` → `set_company_avoid(..., bulk=…)`; when changed, dashboard rebuild **only** (no rescore); **400** when company missing
- `GET /api/company/promote-status` — `?job_id=` → `{ ok, job_id, company_id, promote, touched }` (live Promote for Stop dialog; `company_id` null when blank/ephemeral)
- `GET /company.html` — company-filtered dashboard; `resolve_company` for page title (catalog `display_name` when catalogued); membership via `get_jobs_by_company` (alias or display); computes local-day `since_iso`, loads `get_viewed_today_jobs` for Edited today partition order, loads `get_company_alias_raws` when catalogued, and passes `viewed_today_order`, `company_id=ref.id if ref.catalogued else None`, and `aliases` into `_render_company_dashboard_html` (catalogued pages get tab-row Rename/Delete + optional Aliases H2; ephemeral/uncatalogued hide Rename/Delete and aliases; Back always). Company dashboard has no Companies tab. Stop checkbox (`setInterviewStopped`) when live Promote is on: confirm Stop (Cancel aborts), then Keep/Clear Promote confirm, then `POST /api/interview/stopped`, then `POST /api/company/promote` only on Clear (Keep is a no-op; promote only after stop succeeds; promote failure keeps Stop checked and still runs move/reload).
- `POST /api/portrait/generate` — sync LLM regeneration; returns `{ ok, draft, committed, diff_html }` plus `soft_note` when prepare yields one (e.g. ADR-0006 S8 Empty B PDF tooling missing); requires `default_model`; 503 without model; 400 without context; 409 when generation already in progress; does not write file. Reflection all-empty/invalid corpus → **400** `{ ok: false, error }` (insufficient/skip, not accept-ready). Self-introduction / Reflection hard-fail → **500** with try-again / help-fix error text (no invented draft). Failure envelopes stay `{ ok: false, error }` only (no soft_note on failure)
- `POST /api/portrait/update` — same contract as generate for Update mode (day-window corpus + preserve), including success `soft_note` when present; 409 when that block is busy; same Reflection insufficient / hard-fail envelopes
- `GET /api/portrait/block` — `?block_id=`; returns display text (`display_block_text` — empty voice → sorry placeholder)
- `GET /api/portrait/progress-status` — `?block_id=`; ADR-0010 polled progress for that bootstrap block (`in_progress` / phase / soft `eta_seconds` when measurable / shared-status `message`); idle when not busy; readable while concurrent Generate/Update is refused
- `POST /api/portrait/save` — `{ text, block_id?, accept? }`; writes block file; `accept=true` bumps last-generated day; Reflection accept without a real technical report → **400** (no synthetic `general` report, no date bump); returns `update_enabled` / `update_hint` for chrome refresh
- `GET /api/profile` — `{ ok, values, fields, groups }`; `values` is `runtime_profile.model_dump()`; `fields`/`groups` from `profile_editor` metadata
- `POST /api/profile/save` — JSON object of AppConfig field→value (partial updates: only keys present are merged into live runtime); rejects non-object body and unknown keys (400); forces retain of readonly fields; validates via `AppConfig`; ordering merge → write `profile_path` → `reload_runtime_profile()`; ValidationError / ValueError / TypeError → 400 with Portrait-style envelope; `OSError` → 500 `{ ok: false, error: "failed to write profile" }`. Does not auto-rescore existing jobs.

**Context:**
Originally built with the built-in `http.server`, it has been upgraded to a modern asynchronous stack using **FastAPI** and **Uvicorn**. It provides endpoints like `/`, `/company.html`, `/logs`, `/action/submit_job`, etc. It fetches data via `db.py` and renders HTML via `managers/dashboard_manager.py` (Jinja2 templates). Handlers read `app.state.runtime` (`ServerRuntime`); they do not close over factory arguments.

**Dependencies:**
- `fastapi`, `uvicorn`, `pydantic`
- `spejder.db`, `spejder.workflows`, `spejder.managers.dashboard_manager`, `spejder.managers.profile_editor`
