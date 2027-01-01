# spejder.workflows.place_catalog

**Purpose:** Orchestrate place catalog Stop-promote / Avoid dialog / merge / rename / delete / unused prune. Persistence and `resolve_place` live in `spejder.db.places*`; this module does not run SQL.

**Outcome record — Places catalog like Companies** ([ADR-0015](../docs/adr/0015-places-catalog-like-companies.md)). Stated-place detection and place-only edit: [ADR-0018](../docs/adr/0018-stated-place-detection-and-edit.md). Position merge identity: [ADR-0019](../docs/adr/0019-position-merge-title-company-place-identity.md).

**Stop-promote ask:** When Promote is on for a membership place, Stopping a job asks whether to keep promoting (same Companies Stop ask). Stop itself never silently clears Promote.

**Avoid dialog:** Yes = flag + bulk viewed; No = flag only; Cancel = no change. Future upsert early-views when place resolves Avoid.

**HTTP vs helpers:** Operator / dashboard contract is the Places router — `POST /api/place/promote`, `POST /api/place/avoid` (and merge/rename/delete) calling `set_place_promote` / `set_place_avoid` (and mutations) directly. Workflow helpers `apply_place_stop_promote_choice` / `apply_place_avoid_dialog` are test-facing wrappers that compose the same flag APIs for scenario integration tests; HTTP does not need to route through them.

**API:**
- `apply_place_stop_promote_choice(db_path, job_id, keep=…)` — sets Promote to the keep answer and always marks Touched (test-facing Stop ask).
- `apply_place_avoid_dialog(db_path, place_id, avoid=…, choice='yes'|'no'|'cancel')` — Yes/No/Cancel composition over `set_place_avoid` (test-facing).
- `run_empty_place_prune(db_path, *, on_stage=None) -> list[int]` — stage `empty_places`, then `prune_empty_places`. Used by GUI sync and process-inbox after empty-company prune.
- `merge_places(db_path, place_ids, display_name)` — identity txn via `merge_place_rows` (Promote Touched-merge parity; Avoid=OR), then `merge_duplicate_positions` (title + company + Places catalog identity; skip empty or `unknown`; [ADR-0019](../docs/adr/0019-position-merge-title-company-place-identity.md)), then scoped empty prune of losers. Alias ownership conflict refuses (“merge that place too”). HTTP merge/rename/delete route through these helpers.
- `rename_place` / `delete_place` / `delete_places` — mirror Companies; already-gone delete is soft.
