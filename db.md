# spejder.db

**Purpose:**
Repository pattern — single source of truth for SQLite. Callers use Python structures only; no SQL outside this package.

**Landing-page harvest:**
`jobs.db` holds jobs, `skill_patterns`, `bad_ngram_weights`, and the job↔skill cache. Jobs older than 90 days are pruned on DB open except interview/stopped applied rows. Operator schema table (moved off README; single copy — `config.md` points here):

| Store | Role | Detail |
|-------|------|--------|
| `jobs.db` | Jobs, `skill_patterns`, `bad_ngram_weights`, job↔skill cache | this file |
| `profile.json` | Keywords, paths, LLM, scoring, skill lists, portals | [`config.md`](config.md) |
| Skill filter / bad cloud | Whitelist → blocked → toxicity; forgive; hygiene stages | [`extractors/extractors.md`](extractors/extractors.md) |

**Package layout (pointers):**
- `db/__init__.py` — lazy re-exports via `__getattr__` / `__dir__` / `__all__` (importing `spejder.config` or `db.utils` must not load listings).
- `connection.py` / `schema.py` / `maintenance.py` — connect, CREATE/ALTER, 90-day retention (`JOB_RETENTION_DAYS = 90`), Promote backfill once.
- `queries_*.py` — listings, applied-stage, refresh/rescore scope, signals, row mappers.
- `mutations_*.py` — upsert, pipeline (viewed/applied/hidden/interview), content (cover letter, raw text). `upsert_job` inserts a new row when `position_link` is new; two jobs with the same company and title stay distinct when their links differ ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md) S2 page fill uses that Given).
- `skills_*.py` — patterns, job links, rank, delete, stale cleanup, bad ngrams.
- `companies*.py` / `companies_flag_bits.py` — catalog, merge/rename/delete, Promote/Avoid/Touched bits. Outcome ownership: [`workflows/company_catalog.md`](workflows/company_catalog.md).
- `places.py` (+ later `places_flags*.py` / `places_mutations.py`) — organic place catalog from non-blank `jobs.place` other than leftover blank, alias resolve, list rows. Blank place never catalogued and is not `unknown`. Jobs whose stored place is `unknown` belong to the `unknown` catalog row; Promote and Avoid stay off on `unknown`. No forced Remote. `places` / `place_aliases` tables bootstrap via `CREATE TABLE IF NOT EXISTS` in `places.py` (not `schema.py`). Outcome: [ADR-0015](docs/adr/0015-places-catalog-like-companies.md); stated-place detection: [ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md); position merge identity: [ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md); workflow ownership: [`workflows/place_catalog.md`](workflows/place_catalog.md).
- `deduplication_utils.py` / `utils.py` — position dedupe keys (title + company + Places catalog identity; skip empty or `unknown` place; [ADR-0019](docs/adr/0019-position-merge-title-company-place-identity.md)), link normalization, skill name keys.

**Durable constraints (do not violate):**
- Triage load: `get_jobs_by_category_triage_window` — walk score order; **L** = max non-hidden; soft-hidden in-walk are extras (do not consume L, uncapped until L-th non-hidden). Badge **N** uses `exclude_hidden=False`. Soft-hidden stay on category/stage panels; `hidden` may coexist with `applied`.
- `build_dashboard_record` / listing rows must carry `updated_at` so Python re-sort + soft-in-walk slice matches SQL.
- `clean_job_skills(..., preserve_viewed=False)` may clear viewed only (not via `set_job_viewed(False)`); `preserve_viewed=True` leaves viewed + manual-feedback reason intact.
- Learning uses `reconcile_skill_pattern_learning_scores` (absolute set); do not accumulate Learned via additive `upsert_skill_pattern`.
- Skill name key: `_normalize_skill_name_key` (strip, lower, collapse whitespace) — shared with config sanitizer.
- Interview fields clear with applied=0 via `_INTERVIEW_FIELDS_CLEAR` (also clears cover letter / `cover_letter_requested` / `applied_at`). Soft-hide clear rules on apply/viewed/leave-pipeline stay in `mutations_pipeline.py`.
- Cover letter persistence: first write vs editable re-save (`set_job_cover_letter` / `update_job_cover_letter_text`); product API + request-blocked-after-save owned in [`server.md`](server.md); card Save dirty chrome in [`managers/dashboard_manager.md`](managers/dashboard_manager.md) / [ADR-0005](docs/adr/0005-position-tile-cover-letter-and-description-save-dirty.md).
- `applied_at` two-layer sort (DB `(applied_at IS NULL), applied_at DESC, updated_at DESC` then Python `id` ASC): owned in [`managers/dashboard_manager.md`](managers/dashboard_manager.md) (`dashboard_sorting.py`); first apply sets `applied_at`, re-apply while still applied preserves it.
- Provider link-normalization / `_provider_from_link` contracts (Mandrill unwrap, host shapes, duplicate recognition in parsers): owned in [`jobs.md`](jobs.md) (`parsing/links.py`); db `utils._normalize_position_link` stays the shared canonicalizer.
- 90-day prune exempts only `applied=1 AND (on_interview OR interview_stopped)`. Soft-hidden get no retention exemption.
- Company Avoid / Promote / merge: flag bits + bulk Yes/No/Cancel semantics owned in [`company_catalog.md`](workflows/company_catalog.md); db implements bits and membership mutations without inventing a parallel Avoid skip path.
- Place catalog: organic harvest via `ensure_places_from_jobs` (DISTINCT non-blank `jobs.place` only); blank/whitespace invents no rows and no placeholder names; leftover blank is not `unknown` and does not join the `unknown` row; stored `unknown` is a catalog row for those jobs only. Promote and Avoid stay off on `unknown` (`set_place_promote` / `set_place_avoid` no-op). Remote is never forced — only a literal place string creates a Remote row. `list_place_alias_search_rows` feeds whole-alias fallback and, with `bootstrap=False`, job place-edit name compare without harvesting jobs ([ADR-0018](docs/adr/0018-stated-place-detection-and-edit.md)). Place Promote / Touched / Avoid bits in `places_flags.py` (same bit layout as companies) on real places; `unknown` never Promote or Avoid. `get_promoted_place_keys` omits `unknown`; Apply / Interview auto-Promote skips `unknown`. Manual Promote sets Touched; Touched blocks untouched auto-Promote. Apply / Interview auto-Promote and Unapply idle-clear via `places_flags_auto.py` hooked from `mutations_pipeline.py` (parallel to companies). Avoid early-view on new upsert when place resolves Avoid (`mutations_upsert.py`). Merge/rename/delete/prune in `places_mutations.py`.
- `ensure_db` must not rewrite `IT-DAY Job Portal` or `State of Denmark` (`SOD_PORTAL_SOURCE`) source labels during provider backfill (`maintenance.py` portal allowlist).

**Public surface (representative; full names in modules above):**
`init_db`, `ensure_db`, `upsert_job`, `get_jobs_by_category_triage_window`, `get_viewed_today_jobs`, applied/interview/stopped getters, `get_promoted_company_keys`, `ensure_places_from_jobs`, `list_place_catalog_rows`, `resolve_place`, `place_for_operator_edit`, `get_jobs_by_place`, skill/bad-ngram CRUD, `clean_job_skills`, company merge/rename/delete/list. `set_job_place` writes place only (company and title stay).

**Dependencies:**
- `sqlite3` (stdlib). db does **not** import `spejder.config`.
