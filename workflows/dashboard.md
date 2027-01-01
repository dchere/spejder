# spejder.workflows.dashboard

Accepted harvest: operator landing page is README; dashboard internals (badges, LIMIT L, merge/Promote/Avoid) stay in these notes — [ADR-0013](../docs/adr/0013-operator-landing-page-vs-maintainer-notes.md). Landing one-screen inventory names **Places** with one sentence alongside companies (ADR-0013 S1/S3 after [ADR-0015](../docs/adr/0015-places-catalog-like-companies.md)); Places merge/Promote/Avoid internals stay here / sibling catalog notes, not on the README. Hard cut: durable constraints and pointers here; template/API walls live in code and sibling notes.

Related ADRs: [0015](../docs/adr/0015-places-catalog-like-companies.md) Places catalog like Companies; [0005](../docs/adr/0005-position-tile-cover-letter-and-description-save-dirty.md) position-tile Save; [0009](../docs/adr/0009-portrait-bootstrap-chrome-order-hint-and-shared-status.md) / [0010](../docs/adr/0010-portrait-bootstrap-generate-progress-phases-and-eta.md) Portrait chrome + progress; [0006](../docs/adr/0006-self-introduction-and-reflection.md) / [0007](../docs/adr/0007-self-introduction-no-filler-hard-fail-vs-slice-skip.md) / [0008](../docs/adr/0008-reflection-no-invented-bucket-hard-fail-vs-slice-skip.md) Self-introduction / Reflection; [0003](../docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md) Voice Save; [0012](../docs/adr/0012-site-brand-mark-favicon-report-heading-readme.md) site brand mark.

**Purpose:**
Dashboard extraction for GUI workflows: missing-skill materialization and queued rebuild. Record shaping lives in `dashboard_records.py` (re-exported from `dashboard.py`).

**Landing-page harvest (not on README):**

Requires `serve-gui`. **Tabs:** Relevant / Not relevant = unviewed only; viewed → **Edited today** (local day). **Applied** / **Interview** / **Stopped** = apply pipeline (Interview/Stopped mutually exclusive). Per-card **Hidden** soft-hides in place (`hidden` only). Main dashboard **Show hidden** (session, default off) on Relevant / Not relevant / Applied / Interview / Stopped; Edited today always shows soft-hidden (no control). Company dashboard: no Hidden / Show hidden; soft-hidden still appear in category/stage / Edited today.

**Badges (score arithmetic):** Relevant / Not relevant **N** = full category total including soft-hidden. With Show hidden off on the active R/NR tab, soft-hidden cards use the split form `n + k/N` (**k** in darker grey); otherwise `(n+k)/N` (or plain `n/N` when `k=0`). Applied / Interview / Stopped = single loaded total `(n+k)` (no slash / split).

**List-size / Profile LIMIT `L`:** caps **non-hidden** R/NR cards; soft-hidden in the triage walk are extras and do not consume L (uncapped within the walk — mass soft-hide can inflate rebuild HTML). Applied-stage / Edited today have no triage L.

**Companies Merge:** multi-select Merge (≥2) opens the Companies-tab merge modal with a display-name field (default = first of job-count-DESC candidates); dismiss before submit only; `POST /api/company/merge` then rebuild reload. Full merge/Promote identity rules: [`company_catalog.md`](company_catalog.md).

**Places tab:** Companies-pattern catalog (`btn-places` / `panel-places`); SSR table via `dashboard_places_table.py` with columns Promote, Avoid, Action, Place, Added, Jobs (stats), …, Aliases. Organic rows from non-blank place strings other than leftover blank; blank invents none and does not join `unknown`; stored `unknown` is a catalog row with Promote and Avoid off; Remote not forced. Promote / Avoid / Merge / Rename / Delete handlers and Yes/No/Cancel + merge modals are inlined in `dashboard.html` (APIs under `/api/place/*`). Outcome: [ADR-0015](../docs/adr/0015-places-catalog-like-companies.md); place-only job edit: [ADR-0018](../docs/adr/0018-stated-place-detection-and-edit.md); workflow: [`place_catalog.md`](place_catalog.md). When stored place is `unknown`, the job card shows **Edit place**: the operator catalog-selects or types, aliases are compared and names shown (`GET /api/place/matches`), then confirms (`POST /api/job/place`). Chrome lives in `dashboard_card_place.py` and `templates/partials/dashboard_job_place_edit*`.

**Promote / Avoid:** **Promote** drives the applied-company relevance bonus (user-touched when the operator overrides). **Avoid** toggle shows Yes / No / Cancel (bulk-viewed dialog; early viewed only — no soft-hide / no Avoid score penalty). Owned outcome: [`company_catalog.md`](company_catalog.md). Place Promote/Avoid mirror the same pattern (Places tab wired).

**Toolbar:** Portrait, Regenerate report, Profile, Sync inbox, **Enough for today** (Quit — stops this `serve-gui` only). Sync = same pipeline as startup background sync; mid-sync auto-refresh when new positions insert, end-of-sync reload when later stages rebuild HTML.

**Skills tab:** Block/Delete + **Sync from CV**; Have / Want / Pass; Block teaches bad cloud, Delete does not, Forgive unblocks; Pass = score penalty (`skill_unwanted_penalty`), not Block. Column chrome / widths / centering: [`managers/dashboard_manager.md`](../managers/dashboard_manager.md).

**Other operator facts:** company name → company page; paste full description on Applied cards; saved cover letters under **Show letter**; busy port tries next ports (up to 20). Checking Applied / Interview / Stopped waits for rebuild then reloads onto that tab; Hidden does not auto-switch. Delete removes from DB (same link can return). **Clean skills** re-extracts in background; unchecking Relevant auto-cleans while keeping Viewed.

**Submodules:**
- `dashboard_records.py` — `build_dashboard_record`, `build_viewed_today_dashboard_records` (re-exported from `dashboard.py`).
- `dashboard.py` — `coalesce_rebuild_reasons`, `populate_missing_dashboard_skills` (skills loop when skills are missing or place is empty; leftover blank and new empty same find-place path; `unknown` not retried; rescore after that pass; [ADR-0018](../docs/adr/0018-stated-place-detection-and-edit.md)), `DashboardRebuildQueue` (`queue` / `start_worker` / `rebuild` / `is_idle` / `wait_until_idle`).

**Pointers (not restated here):**
- Triage SQL / soft-hide / `updated_at` parity: [`db.md`](../db.md) (`get_jobs_by_category_triage_window`, badge counts).
- Templates / JS partials: `templates/dashboard.html`, `company_dashboard.html`, `templates/partials/dashboard_*.{css,js}`; include order and tab-wait FOUC rules live in those files + `tests/test_dashboard_templates.py`.
- Profile panel UX: [`managers/profile_editor.md`](../managers/profile_editor.md).
- Portrait panel: [`user_portrait.md`](user_portrait.md).

**Constraints:**
- Explicit imports only. Callers keep `from spejder.workflows.dashboard import …`; `dashboard_records.py` must not import `dashboard.py`.
- Mutable dashboard runtime state stays on each `DashboardRebuildQueue` instance — no module-level mutable globals.
- Preserve rebuild behavior and logging semantics during extraction.
- `_rebuild_active` is set immediately before `rebuild()` so `is_idle()` is not briefly true between dequeue and start; `wait_until_idle` blocks until idle + empty queue (Sync inbox stays disabled until regeneration finishes).

**Context:**
Extracted from `gui.py` so that module focuses on server orchestration while rebuild/threading stays here.
