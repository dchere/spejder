# spejder.workflows.gui

**Purpose:**
GUI server orchestrator (`serve_gui`) that handles profile/path setup, background sync wiring, dashboard queue wiring, and FastAPI server startup.

**API:**
- `serve_gui`

**Context:**
Extracted workflow module. `gui.py` now focuses on server orchestration + dependency wiring and delegates:
- dashboard rebuild queue to `spejder/workflows/dashboard.py`; the queue uses builders defined in `dashboard_records.py` (re-exported from `dashboard.py`)
- background inbox synchronization to `spejder/workflows/gui_sync.py`

**Constraints:**
- No wildcard imports (`import *`) anywhere in this module; use explicit imports for all dependencies.
- Keep mutable runtime state invocation-scoped for server orchestration concerns; dashboard mutable state is encapsulated in `DashboardRebuildQueue`.

**Background sync:**
The background sync pipeline (see `gui_sync.md`) lives in `spejder/workflows/gui_sync.py` (`GuiSyncContext`, `InboxSyncRunner`, `run_inbox_sync`). `serve_gui` performs a **linear startup**: start the dashboard rebuild worker, queue a blocking startup snapshot rebuild (`wait_until_idle`), then start the HTTP server. Post-bind browser open (unless `--no-open`) and “Opened in …” messaging are driven by `start_server`’s bound-port `on_bound(host, selected_port)` notification — not the preferred `port` — which starts a single daemon thread (~1s delay then open + `InboxSyncRunner.trigger()`). `trigger()` stays post-bind GUI ownership (same entry point as the dashboard **Sync inbox** button: mid-sync gated dashboard refresh + `reload_generation`, plus an end-of-sync re-bump when later stages queued rebuilds after a successful mid-refresh). First browser paint may show the pre-ingest startup snapshot; when ingest inserts new positions the client auto-reloads after the mid-sync rebuild, then again at end-of-sync onto enrichment-complete HTML when later rebuilds ran. `trigger_inbox_sync` / `get_inbox_sync_status` are passed into the FastAPI app for that button. `serve-gui` CLI startup validates the language checker and configured translation model slots via `COMMAND_INIT` before the server starts; slots 2–3 are optional. `serve_gui` sets `GuiSyncContext.sync_log_path` to `os.path.join(report_dir, "sync.log")` so each background sync appends an event log under the report directory. The runner wires `after_ingest_dashboard_refresh` on the per-run context (not on the frozen base).

**Bound port / auto-open:**
When preferred `server_port` is busy, auto-open and any post-bind URL messaging that should match the live server use the actually bound port (not the requested preferred port). Busy preferred port tries the next ports (up to 20). Open `report.html` only via `serve-gui`; `file://` feedback falls back to `http://127.0.0.1:8765`.

**Quit / shutdown:**
Main-dashboard **Enough for today** (`POST /api/shutdown`) ends **this** `serve_gui` / uvicorn process only — it does not kill other listeners on the host. `start_server` owns the shutdown hook (`server.should_exit`).

**Skills rematerialize:**
`serve_gui` constructs one process-wide `SkillsRematerializeCoordinator` (see `skills_rematerialize.py` / `job_enrichment.md`), passes it into `populate_missing_dashboard_skills` for sync batch drain, and into `create_app` / `ServerRuntime.skills_rematerialize` so `POST /api/job/clean-skills` can `ensure(job_id)` without a full inbox sync.

**Profile persistence:**
`_persist_runtime_profile` / `_reload_runtime_profile` are passed into the FastAPI app. Dashboard Profile save (`POST /api/profile/save`) writes the validated profile to `profile_path` and calls `reload_runtime_profile()` so the same live `runtime_profile` object used by Sync and scoring is updated in place. Path-validity ownership, invalid-only cues, Save path gate, and startup landing on Profile when path problems exist: [ADR-0011](../docs/adr/0011-profile-path-validity-ownership-and-cues.md).

See `spejder/workflows.md` for the workflow-level summary.
