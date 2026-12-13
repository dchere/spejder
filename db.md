# spejder.db

**Purpose:**
Implements the Repository Pattern, acting as the strict single source of truth for all SQLite database operations.

**Landing-page harvest:**
`jobs.db` holds jobs, `skill_patterns`, `bad_ngram_weights`, and the job↔skill cache. Jobs older than 90 days are pruned on DB open except interview/stopped applied rows. Operator schema table (moved off README; single copy — `config.md` points here):

| Store | Role | Detail |
|-------|------|--------|
| `jobs.db` | Jobs, `skill_patterns`, `bad_ngram_weights`, job↔skill cache | this file |
| `profile.json` | Keywords, paths, LLM, scoring, skill lists, portals | [`config.md`](config.md) |
| Skill filter / bad cloud | Whitelist → blocked → toxicity; forgive; hygiene stages | [`extractors/extractors.md`](extractors/extractors.md) |

**API:**
- `init_db(db_path)`
- `get_relevant_jobs(db_path, ...)`
- `upsert_job(db_path, entry)` — re-ingesting an existing `position_link` merges empty `place`/`company` and longer `raw_text`; a new URL with matching normalized company+title updates the **oldest** matching row instead of inserting
- `set_job_place(db_path, job_id, place)`
- `batch_update_and_delete_jobs(db_path, updates, deletes)`
- `replace_job_skills(db_path, job_id, skill_names) -> bool` — delete/replace job skill links; returns `False` when normalized key set unchanged; `set_job_skills` delegates here
- `clean_job_skills(db_path, job_id, *, preserve_viewed=False) -> dict | None` — delete that job's `job_skills` rows only (leaves `skill_patterns` and the job) so the GUI rematerialize path can re-extract. Returns `None` when the job is missing, else `{viewed_cleared}`. Unless `preserve_viewed` is true: when the job is viewed and not applied, on interview, or stopped, sets `viewed=0` only (does not clear applied or interview fields; not `set_job_viewed(False)`); when `relevance_reason` is `manual_feedback=relevant` or `manual_feedback=not relevant`, clears that reason and leaves `category` / `relevant` unchanged. When `preserve_viewed` is true, leaves `viewed` and manual-feedback `relevance_reason` intact and returns `viewed_cleared=false` (dismiss auto-clean path)
- `get_job_by_id(db_path, job_id) -> dict | None` — full job row (same shape as active-rescore listings) for materialize/rematerialize
- `get_job_skills(db_path, job_id)` — raw cached skill names for one job (unfiltered; use `extractors.skill_extractor.get_job_skills_filtered` for display/scoring)
- `get_job_skills_for_jobs(db_path, job_ids)` — batch variant; returns `{job_id: [names]}` in one query (unfiltered)
- `delete_skill_from_db(db_path, skill_name)` — removes `skill_patterns` rows and all `job_skills` links for one normalized skill key; returns `{skill_rows_deleted, job_skill_links_deleted, affected_job_ids}`
- `count_jobs_with_skill_links(db_path)` — distinct jobs with at least one `job_skills` row (denominator for Skills tab job share %)
- `get_top_skills_by_job_links(db_path, limit, exclude_keys=None)` — skill names ranked by `job_skills` link count; excluding normalized keys. **Dual filter for eligible skills:** `INNER JOIN job_skills` (only skills with at least one job link) **and** `COALESCE(sp.occurrences, 0) >= 1` (pattern-learning counter must be positive — excludes orphan `skill_patterns` rows that never graduated from the learning pipeline). **Tie-break:** equal link counts sort alphabetically by `sp.name` (`ORDER BY link_count DESC, sp.name ASC`).
- `count_bad_ngrams(db_path)` — row count in `bad_ngram_weights`
- `summarize_bad_ngrams(db_path)` — `{ngram_count, total_weight, max_weight}` for Skills-tab status
- `get_bad_ngram_weights(db_path, ngrams)` — batch lookup `{(ngram, gram_size): weight}`
- `upsert_bad_ngrams(db_path, ngrams, increment=1, max_weight=None)` — increment weights for bigram/unigram keys; optional per-key cap
- `upsert_bad_ngram_counts(db_path, counts, max_weight=None)` — batch variant `{ (ngram, gram_size): increment }` in one transaction; caps with `MIN(cap, weight + delta)` when `max_weight > 0`
- `decrement_bad_ngram_counts(db_path, counts)` — subtract weights; delete rows at ≤ 0 (forgive path)
- `cleanup_blocked_skills_from_db(db_path, blocked_skills)` — dedupes blocked skill names via `_normalize_skill_name_key`, delegates each to `delete_skill_from_db`, returns aggregated `{skills_processed, skill_rows_deleted, job_skill_links_deleted, affected_job_ids}`
- `cleanup_stale_low_share_skills_from_db(db_path, protected_keys)` — delete-only retention: age-eligible `skill_patterns` (`created_at` parseable and older than `SKILL_RETENTION_DAYS` = `JOB_RETENTION_DAYS` (90)) whose Job share `position_pct` is `< SKILL_STALE_JOB_SHARE_PCT_THRESHOLD` (0.1). Skips empty/null/unparseable `created_at` and normalized `protected_keys`. Uses shared `position_pct` (same rounding as Skills tab). Returns `{skills_deleted, skill_rows_deleted, job_skill_links_deleted, affected_job_ids, skills_considered, skills_skipped, deleted_skill_names}`. Does not touch profile, `blocked_skills`, or bad cloud.
- `position_pct(position_count, jobs_with_skills)` — Skills-tab Job share formula (`round(100.0 * count / denom, 1)`; 0 when denom or count ≤ 0); shared by UI and stale cleanup
- `get_skill_patterns(db_path, enabled_only=True)` — returns skill pattern rows including `created_at` (ISO timestamp when first stored in `skill_patterns`); default SQL order remains `weight DESC, occurrences DESC, name ASC` for callers that rely on it
- `upsert_skill_pattern(...)` — insert/update a pattern; `occurrences_inc` / `weight_inc` are **additive** (seed/helpers). Learning must not use this to accumulate Learned.
- `reconcile_skill_pattern_learning_scores(db_path, scores_by_name)` — set `occurrences`/`weight` from the current learning batch (absolute scores by `name_key`); zeros every other row. First learning pass after upgrade is the migration for inflated additive totals. Does not insert new patterns.
- (And many more database query functions)

**Context:**
Extracted from `jobs.py`. The rest of the application (including business logic in `jobs.py` and `workflows.py`) only interacts with abstract Python data structures (lists, dicts, tuples) and never executes SQL directly. This ensures complete isolation of the persistence layer.

**Query modules (`queries.py` facade):**
- `queries_listings.py` — category/company/viewed listings plus `_JOB_SELECT_COLS`
  - `get_jobs_by_category_triage_window(db_path, category, non_hidden_limit, unviewed_only=False)` — triage panel fetch (rebuild / inbox report / enrichment report): walk score order (`relevance_score DESC, updated_at DESC, id ASC`); count only non-hidden toward `L`; include soft-hidden encountered before the L-th non-hidden; stop after L non-hidden. Soft-hidden extras do **not** consume L and are **uncapped** within the walk — a long run of high-score soft-hidden before the L-th non-hidden loads all of them (can inflate rebuild HTML / materialize scope after mass soft-hide; no separate soft-extra cap by design). Does **not** change `get_jobs_by_category` LIMIT (= row count). Always includes soft-hidden (no `exclude_hidden` flag).
  - `get_viewed_today_jobs(db_path, since_iso, limit=0)` — `viewed=1 AND applied=0 AND updated_at IS NOT NULL AND updated_at >= since_iso` (includes soft-hidden), order `updated_at DESC` (Edited today tab; uncapped when `limit=0`)
  - `local_day_start_utc_iso()` — local timezone midnight → UTC ISO (same string style as mutation timestamps); callers pass this as `since_iso`
- `queries_applied.py` — applied-stage getters
  - `get_applied_jobs()` — `applied=1` and not on interview/stopped (Applied tab); includes soft-hidden (`hidden=1`) applied rows
  - `get_all_applied_jobs()` — all `applied=1` rows (skill learning, enrichment, raw-text)
  - `get_interview_jobs()` — `applied=1 AND on_interview=1`; includes soft-hidden
  - `get_stopped_interview_jobs()` — `applied=1 AND interview_stopped=1`; includes soft-hidden
  - `get_applied_pipeline_company_keys(db_path) -> set[str]` — old scoring set: union of alias keys for companies with ≥1 applied∧¬stopped job, **minus** the union of alias keys for companies with any applied+stopped job (`non_stopped − stopped`). A company with any stopped job is excluded entirely even if it also has applied∧¬stopped jobs. Same rule as one-shot Promote backfill. Scoring no longer uses this; see `get_promoted_company_keys`. Blank companies ignored; ephemeral companies contribute their single normalize/canonicalize key
  - Applied-stage listings sort by `(applied_at IS NULL), applied_at DESC, updated_at DESC` (dated rows first; null `applied_at` last)
- `queries_refresh.py` — description refresh, scoring candidate rows, active rescore scope
  - `get_jobs_for_active_rescore()` — jobs where `applied=1 OR on_interview=1 OR interview_stopped=1 OR COALESCE(viewed,0)=0` (mirrors `job_in_active_rescore_scope`; Hidden stays in scope)
  - `get_job_scope_flags(db_path, job_id) -> dict | None` — lightweight `{viewed, applied, on_interview, interview_stopped}` for live mid-batch scope re-checks; `None` when the job is missing
  - `get_jobs_for_description_refresh(..., unviewed_only=False)` — always skips `applied=1`; optional `unviewed_only` (default False preserves CLI `refresh-descriptions`); Hidden is not filtered here
  - `get_jobs_for_description_triage(db_path, *, limit=0)` — thin wrapper: `missing_only=True, unviewed_only=True` for ingest description generation and sync empty-inbox early-exit probes (Hidden included; viewed non-pipeline excluded)
- `queries_signals.py` — dedupe, merge, and suggestion queries
- `queries_rows.py` — shared SQL row → dict mappers

`db/__init__.py` lazily re-exports the public API from `connection` / `skills` / `queries` / `mutations` / `utils` via `__getattr__` and `__dir__` (plus `__all__`). `from spejder.db import get_relevant_jobs` is unchanged; importing `spejder.config` or `spejder.db.utils` does not load `queries_listings`. Callers should not import submodules unless testing internals.

**Mutation modules (`mutations.py` facade):**
- `mutations_upsert.py` — `upsert_job` (after a true INSERT, same txn before commit: if resolved catalog company has Avoid, set that job `viewed=1, hidden=0`), `update_jobs_relevance`, `delete_jobs`, `update_job_source`, `batch_update_and_delete_jobs`
- `mutations_pipeline.py` — viewed/applied/hidden/interview/feedback plus `_INTERVIEW_FIELDS_CLEAR` / `_HIDDEN_CLEAR_IF_VIEWED_OR_APPLIED`; Apply / Interview-true auto-Promote (untouched only, via `ensure_company_for_raw` for non-blank); Unapply / unview / not-relevant clear Promote when untouched and idle (no remaining applied∧¬stopped membership jobs). Stop does **not** mutate Promote (client dialog → `POST /api/company/promote`)
- `mutations_content.py` — summary/description/place/title_english, applied raw-text, cover letter (`set_job_cover_letter` write-once; `update_job_cover_letter_text` editable bump for ADR-0003 day windows)
- `mutations.py` re-exports every public name; `db/__init__.py` is unchanged

**Skill modules (`skills.py` facade):**
- `skills_patterns.py` — get/upsert/migrate/`_skill_to_regex_simple`
- `skills_links.py` — job_skills CRUD only (`replace`/`set`/`get`/`clear`/`get_job_ids_for_skill`)
- `skills_rank.py` — `count_jobs_with_skill_links`, `get_top_skills_by_job_links`, `count_job_links_for_skills`, `position_pct`
- `skills_delete.py` — `delete_skill_from_db`, `cleanup_blocked_skills_from_db`
- `skills_cleanup.py` — `cleanup_stale_low_share_skills_from_db` (`SKILL_RETENTION_DAYS`, `SKILL_STALE_JOB_SHARE_PCT_THRESHOLD`)
- `skills_bad_ngrams.py` — `bad_ngram_*`
- `skills.py` re-exports every public name; `db/__init__.py` lazily maps them via `_EXPORTS` / `__getattr__` / `__dir__` (same as the queries facade)

**Connection (`connection.py`):**
- Keeps `_connect`, `get_job_link`, `ensure_db` (one connection and one commit for schema/maintenance, as before)
- `schema.py` — CREATE/ALTER/`jobs_new`/skill tables/`applied_at` backfill; `companies.flags INTEGER NOT NULL DEFAULT 0` (`apply_schema(cur)`)
- `maintenance.py` — title sanitize, link canonicalize/dedupe, source backfill, Emerson migrate, LinkedIn noise-title prune + 90-day age retention (`apply_maintenance(cur)`; `JOB_RETENTION_DAYS = 90`)
- `ensure_db`: after `ensure_companies_from_jobs`, one-shot `backfill_promote_flags_from_pipeline` when `companies.flags` was missing before schema (Promote bit from `get_applied_pipeline_company_keys` = `non_stopped − stopped`; touched left clear). Second `ensure_db` does not re-run backfill once the column exists. `companies_flags_column_missing` lives in leaf `companies_flag_bits.py` so `ensure_db` does not circular-import `companies`

**Dependencies:**
- `sqlite3` (stdlib). db does **not** import `spejder.config`.

**Company catalog (`companies.py` / `companies_catalog.py` / `companies_mutations.py` / `companies_flag_bits.py` / `companies_flags.py` / `companies_flags_auto.py`):**
- **Outcome record (Company merge Promote respects Touched):** owned in `workflows/company_catalog.md` / [ADR-0002](docs/adr/0002-merge-promote-respects-touched.md).
- **Outcome record (Company Avoid flag):** owned in `workflows/company_catalog.md` — Avoid bit on `companies.flags` (same pattern as Promote/Touched); independent of Promote; early viewed only (no soft-hide, no Avoid score penalty, no parallel Avoid skip path); toggle Yes/No/Cancel; Off+Yes unviews all safe non-pipeline viewed membership jobs without clearing Promote/Touched; merge Avoid = OR of participants.
- Tables `companies(id, display_name, flags INTEGER NOT NULL DEFAULT 0, created_at, updated_at)` and `company_aliases(company_id, alias_raw, alias_key UNIQUE, created_at)` (manual alias cleanup on delete; SQLite FK pragma not enabled). **No** `jobs.company_id` FK; `upsert_job` does **not** auto-create catalog rows. Flag bits + pure helpers in leaf `companies_flag_bits.py` (no `companies` import): `COMPANY_FLAG_PROMOTE = 1`, `COMPANY_FLAG_PROMOTE_TOUCHED = 2`, `COMPANY_FLAG_AVOID = 4`, `company_has_flag`, `with_flag`, `companies_flags_column_missing`, `merge_promote_flags` (ADR-0002: if any Touched, Promote=OR among touched only and Touched stays on; else Promote=OR of all and Touched iff Promote disagreed; Avoid=OR). Set/status helpers in `companies_flags.py` (lazy-imports `companies` inside functions; re-exported via `companies.py` / `db/__init__.py`): `ensure_company_for_raw`, `get_promoted_company_keys`, `set_company_promote`, `set_company_avoid`, `promote_status_for_job`. `set_company_avoid(db_path, company_id, avoid, *, bulk)` — same txn: flag bit; `bulk=False` flag only; `bulk=True` On → `viewed=1, hidden=0` for membership `viewed=0`; Off → dedicated `viewed=0` only for membership `viewed=1` ∧ not applied/on_interview/interview_stopped (COALESCE 0) — **never** `set_job_viewed(False)` (would clear Promote) and never mutates Promote/Touched. Auto-promote / idle-clear / backfill live in `companies_flags_auto.py` and are re-exported from `companies_flags.py`: `auto_promote_if_untouched`, `auto_clear_promote_if_untouched_and_idle`, `backfill_promote_flags_from_pipeline`.
- `ensure_companies_from_jobs(db_path)` — idempotent bootstrap from `DISTINCT` non-blank `jobs.company`; `alias_key = company_alias_key(raw)` = `_normalize_company_key(_canonicalize_company_for_dedupe(raw))`. Called from `ensure_db` (after schema/maintenance) and when building the Companies tab list. Apply / Interview also call `ensure_company_for_raw` for non-blank companies so Promote always has a catalog target (never auto-create on blank).
- `resolve_company(db_path, raw) -> CompanyRef` — catalogued → `id` + `display_name` + all alias `keys`; else ephemeral (`id=None`, single key). Blank → empty keys (never catalogued).
- `list_company_catalog_rows` / `_stage_bucket` live in `companies_catalog.py` (re-exported from `companies.py`); other lookups stay in `companies.py`; writes in `companies_mutations.py` (`merge_company_rows` / `rename_company_row` / `delete_company_row` / `delete_company_rows` / `prune_empty_companies`), also re-exported from `companies.py` for `workflows.company_catalog` and the Companies tab SSR. `delete_company_rows(db_path, company_ids)` — one connection / one commit; dedups positive ids (order preserved); per id cascade-deletes company + aliases + membership jobs (`job_skills` then `jobs`) or records soft `already_gone_ids`; returns `{ company_ids, deleted_ids, already_gone_ids, jobs_deleted, count }`; exception before commit → nothing applied. `delete_company_row` is a thin single-id wrapper. `prune_empty_companies(db_path, company_ids=None)` deletes zero-membership catalog rows (optional id filter); merge uses a loser-id scoped call, while GUI sync / `process-inbox` also invoke a full-catalog prune via `workflows.company_catalog.run_empty_company_prune` after profile keyword learning. `list_company_catalog_rows` bootstraps via `ensure_companies_from_jobs`, then one job scan (alias-key membership via `company_alias_key` / `key_to_ids`, same identity as `resolve_company`) returns per company `created_at`, `promote` (Promote bit), `avoid` (Avoid bit), `flags`, `job_count`, `not_viewed_count` (membership jobs with `viewed=0`, soft-hidden included — no stage filter), `relevant_count`, `not_relevant_count`, `applied_count`, `interview_count`, `stopped_count`, `alias_count`. Default row order: SQL name A→Z. Soft-hidden included (no `hidden=0` filter). Stage buckets are exclusive (Stopped → Interview → Applied → category Relevant/Not relevant); applied jobs never count in Relevant/Not relevant; no Edited-today carve-out.
- `merge_company_rows` / `rename_company_row` reject with `ValueError` when `company_alias_key(display_name)` is already owned by a company **outside** the merge set / rename target (“already used by … — merge that company too/instead”). Merge bulk-repoints loser aliases (`UPDATE company_aliases SET company_id=survivor WHERE company_id=loser`) so every participant alias key — including prior rename spellings — lands on the survivor, then inserts the display alias and rewrites jobs; UNIQUE `alias_key` already prevents dual ownership. Job rewrite uses only the survivor/target’s own alias keys after a successful display-alias insert (never unions a foreign key). Merge flags (7C): Promote prefers Touched per ADR-0002 (if any Touched: Promote=OR among touched only, Touched on; else Promote=OR of all, Touched iff Promote disagreed); Avoid = OR of participants.
- `get_jobs_by_company` resolves the query string and returns jobs whose company key is in the resolved `CompanyRef.keys` (alias bookmarks work). **Tradeoff:** membership is by alias key, not exact `jobs.company` text, so the query loads all non-blank-company rows and filters in Python. Fine for personal DBs; SQL `company IN (alias_raws)` would miss raw strings that canonicalize to a member key but are not stored as that alias_raw. A denormalized `jobs` key column (or precomputed raw set that covers every observed spelling) would be needed to push filtering into SQL.

**Position deduplication (`deduplication_utils.py`):**
- `_position_dedupe_key(company, title, place="", *, company_key=None)` — normalized `company|title` key for all sources; optional `company_key` from `resolve_company(...).dedupe_key` so catalog aliases collide (upsert + `merge_duplicate_positions` pass resolved keys)
- `_canonicalize_company_for_dedupe(company)` — when the label contains `part of …` at a phrase boundary (`^` or after `,`/`;`), keys use the parent segment after that phrase (e.g. subsidiary names → parent group); does not match inside words like `Counterpart of`
- `_canonicalize_title_for_dedupe(title, place="")` — strips EU gender markers like `(m/f/d)`, expands common abbreviations (`SW`→`Software`, `Sr.`→`Senior`), and removes a trailing `, City` when `City` matches `place` (exact or `place` prefix with word boundary after the city key) or when `City` is in `DANISH_CITY_ALLOWLIST_KEYS` and `place` is empty/`unknown` or matches `place`; `(Senior)` role qualifiers are kept
- `DANISH_CITY_ALLOWLIST_KEYS` — maintain entries as ASCII-normalized keys (`ø`→`o`, `æ`→`ae`, `å`→`a` before keying); runtime folding applies the same transliteration for lookup
- **Tradeoff:** same title at the same company with different allowlisted trailing cities may still merge when `place` is empty/`unknown` (e.g. `Engineer, Copenhagen` vs `Engineer, Odense`); tightening requires a known `place` that does not match the trailing city
- `_merge_duplicate_into_keeper`, `_merge_raw_text` — shared merge rules used by `upsert_job` and `jobs/deduplication.merge_duplicate_positions`; merge ORs `hidden` onto the keeper unless viewed/applied wins (then `hidden=0`)
- `get_all_jobs_for_dedupe` / `_row_to_dedupe_item` include `hidden`; `batch_update_and_delete_jobs` update tuples are `(company, title, place, work_type, raw_text, viewed, applied, hidden, updated_at, id)`

**Skill name keys (`utils.py`):**
- `_normalize_skill_name_key(name)` — shared membership key: strip, lower, collapse whitespace (`" ".join((name or "").strip().lower().split())`). Used by skill table lookups, config sanitizer (`_skill_list_key` alias), profile toggle/remove/block, scoring, and suggestions. Extractor display cleanup may call it last after phrase-strip and length gates. Stored profile display names collapse whitespace but keep case.

**Link normalization (`utils.py`):**
- `_decode_mandrill_track_link`: unwraps Mandrill `track/click` URLs (base64 JSON payload → destination URL). Requires `base64` and `html.unescape`.
- `_normalize_position_link`: canonical position URLs per provider. Career-alert additions:
  - **The Hub:** `https://thehub.io/jobs/{hex}` (12+ hex chars); Mandrill links decoded first.
  - **Danfoss:** `jobs.danfoss.com/job/...` — strips query/fragment, keeps `scheme://netloc/path`.
  - **Vestas:** `careers.vestas.com/job/.../{numeric_id}` — strips query/fragment, keeps `scheme://netloc/path`.
  - **Oracle CX:** `*.fa.[a-z0-9]+.oraclecloud.com` with `/CandidateExperience/` and `/job/{id}` — strips `:443`/`:80`, canonical `https://{netloc}{path}`.
  - **Emerson Career Site:** same Oracle FA path shape on host `hdjq.fa.us2.oraclecloud.com` (`EMERSON_ORACLE_FA_HOST` in `utils.py`).
  - **Google Careers:** `www.google.com/about/careers/applications/jobs/results/{id}-…` (or same path on `careers.google.com`) — passthrough: keeps original scheme, host, path, and full query string; HTML-entity unescapes the link (`&amp;` → `&`); strips fragment and trailing slash on path only (does not rewrite to `careers.google.com`).
  - **Teamtailor:** `{tenant}.teamtailor.com/jobs/{numeric_id}[-slug]` — strips query/fragment, keeps `scheme://netloc/path`.
  - **HR-Manager:** `hr-manager.net` / `*.hr-manager.net` — identity in query (`ProjectId` required and non-empty; keep non-empty `cid`/`DepartmentId` when present; drop `MediaId`/`SkipAdvertisement`; stable alphabetical param order; no path rewrite). No `ProjectId` or blank `ProjectId=` → full-query passthrough (strip fragment, rstrip path `/` only). Already path-only rows are not repaired by this change.

- `_provider_from_link`: returns display source label (`The Hub`, `Vestas`, `Oracle CX`, `Emerson Career Site`, `Djinni`, `Teamtailor`, `Google Careers`, etc.). Emerson host is checked before the generic Oracle FA rule.
- `_is_djinni_position_link`: shared Djinni job URL check (`djinni.co/jobs/{numeric_id}`); used by `_is_job_link`, `_normalize_position_link`, and `_provider_from_link`.
- `_is_teamtailor_position_link`: shared Teamtailor job URL check (`*.teamtailor.com/jobs/{numeric_id}`); used by `_is_job_link`, `_normalize_position_link`, and `_provider_from_link`. Career-site / marketing hosts without `/jobs/{id}` are not jobs.
- `get_job_link` (`connection.py`): returns `position_link` row for a job id; lives next to `_connect` to avoid circular imports with `utils.py`.
- `ensure_db` (`connection.py`): after source backfill from `_provider_from_link`, migrates existing Emerson Oracle FA rows — `source` → `Emerson Career Site` (when blank or `Oracle CX`), `company` → `Emerson` (when blank or `Emerson Career Site`).

**Interview stage columns (`jobs` table):**
- `on_interview INTEGER DEFAULT 0` — mutually exclusive with `interview_stopped`; only settable when `applied=1`
- `interview_stopped INTEGER DEFAULT 0` — clears `on_interview` when set; only settable when `applied=1`
- `company_feedback TEXT` — free-text notes on stopped cards; only writable when `interview_stopped=1`
- `set_job_applied(False)`, `set_job_viewed(False)`, `set_job_feedback("not relevant")`, and `batch_update_and_delete_jobs` update tuples with `applied=0` all clear interview fields via shared `_INTERVIEW_FIELDS_CLEAR` (`on_interview=0`, `interview_stopped=0`, `company_feedback=NULL`, `cover_letter=NULL`, `cover_letter_requested=0`, `applied_at=NULL`) alongside `applied=0`
- `set_job_applied(True)` sets `applied_at=COALESCE(applied_at, ?)` so re-saving an already-applied job does not shift the date; first apply and re-apply after unapply get a fresh timestamp; also clears `hidden=0`
- `set_job_viewed(True)` also clears `hidden=0`
- Leaving applied clears soft-hide: `set_job_applied(False)` sets `hidden=0`; `set_job_viewed(False)` and `set_job_feedback("not relevant")` set `hidden=CASE WHEN applied=1 THEN 0 ELSE hidden END` (non-applied soft-hide kept)
- `ensure_db` backfills `applied_at` from `updated_at` for existing `applied=1` rows when the column is missing or null
- `set_job_interview_stopped(False)` (unstop) clears only `interview_stopped`; preserves `company_feedback`
- Mutations: `set_job_on_interview`, `set_job_interview_stopped`, `set_job_company_feedback`
- Legacy `description_raw` → `jobs_new` migration copies `on_interview`, `interview_stopped`, and `company_feedback` when source columns exist; both legacy `jobs_new` CREATE TABLE blocks include `hidden INTEGER DEFAULT 0` (value still backfilled via ALTER when missing on live `jobs`)
- Duplicate link-recognition patterns also live in `jobs/parsing/links.py` (`_is_job_link`) per project convention.

**Hidden column (`jobs.hidden`):**
- `hidden INTEGER DEFAULT 0` — soft-hide without changing `category`, scores, description, viewed/applied/interview, or `job_skills`
- `set_job_hidden(True|False)`: `UPDATE … SET hidden=?, updated_at=…` only (no park branch; does not clear pipeline flags)
- Soft-hidden rows stay on their category/stage panels; main client filters with Show hidden. `hidden=1` **may coexist** with `applied=1` (and viewed). Apply/viewed-true still clear `hidden=0`. Unapply / unview / not-relevant clear soft-hide when leaving applied (see leave-pipeline bullet above). Dedupe/merge still forces `hidden=0` when viewed/applied win (`upsert_job` `_HIDDEN_CLEAR_IF_VIEWED_OR_APPLIED`; `batch_update_and_delete_jobs`; `_merge_duplicate_into_keeper`)
- `get_viewed_today_jobs` — viewed, non-applied rows with `updated_at >= since_iso` (includes soft-hidden; local day start as UTC ISO via `local_day_start_utc_iso`); order `updated_at DESC`; no separate count helper (UI uses `len(items)`). Tradeoff: other writes that bump `updated_at` can pull already-viewed jobs into the tab for the local day.
- Category helpers (`get_jobs_by_category`, count, paged) default `exclude_hidden=True` → `AND COALESCE(hidden,0)=0`; dashboard badge totals (`get_jobs_count_by_category` for Relevant/Not relevant `data-total` / **N**) pass `exclude_hidden=False` so soft-hidden count in **N**; rebuild triage load uses `get_jobs_by_category_triage_window` (L = max non-hidden; soft-hidden in walk are extras — they do not consume L and are uncapped until the L-th non-hidden); `get_jobs_by_category` LIMIT remains raw row count for skill learning and other callers (`exclude_hidden=False` for learning)
- Applied / interview / stopped getters **include** soft-hidden rows; `get_relevant_jobs` (inbox summary) still excludes hidden
- Included in `_JOB_SELECT_COLS` and row mappers; `get_jobs_by_company` returns `hidden` for company dashboard (soft-hidden partition into category/stage / Edited today; always visible there)
- `updated_at` is also in `_JOB_SELECT_COLS` / `_map_full_job_row` (company/applied category column is index 23 after `updated_at`); triage records from `build_dashboard_record` / inbox / enrichment builders must carry `updated_at` so Python re-sort (`_sort_positions_unviewed_then_score`) then `slice_triage_by_non_hidden_limit` matches SQL walk order on equal scores (dropping it makes empty-key ties sort by `id` only and can drop soft-in-walk extras)
- No 90-day retention exemption for soft-hidden (same age-out as other non-interview rows)

**Cover letter columns (`jobs` table):**
- `cover_letter TEXT` — saved cover letter text for an applied job; first write via `set_job_cover_letter` (write-once helper) or editable re-save via `update_job_cover_letter_text` (product API `/api/applied/cover-letter` — bumps `updated_at` for ADR-0003 day windows)
- `cover_letter_requested INTEGER DEFAULT 0` — user checked “Cover letter” on the applied card; toggled via `set_job_cover_letter_requested` until text is saved (stays requested once letter text exists)
- Cleared with `_INTERVIEW_FIELDS_CLEAR` when `applied=0`

**Applied date (`jobs.applied_at`):**
- `applied_at TEXT` — ISO timestamp set on first apply; preserved on re-apply while still applied; cleared when `applied=0`
- Listed in `_JOB_SELECT_COLS` (shared by all full-row listing queries in `queries_listings.py`) and mapped in `_map_full_job_row` / `_map_applied_job_row`
- **Two-layer sort for applied-stage dashboard tabs:** DB queries above establish primary order by apply date (`(applied_at IS NULL), applied_at DESC, updated_at DESC`); `dashboard_sorting._sort_applied_positions` re-sorts in Python with the same date layers plus `id` ASC for stability (null/empty/invalid dates last). Missing `applied_at` is rare (legacy/unbackfilled; normal apply sets it)

**90-day retention (`ensure_db`):**
- Auto-prunes rows where `created_at` is older than `JOB_RETENTION_DAYS` (90)
- Exempt: `applied=1 AND (on_interview=1 OR interview_stopped=1)` — interview/stopped pipeline jobs are kept
- Plain `applied=1` rows (not on interview/stopped) still age out by `created_at`
- Demotion edge case: unchecking **On interview** or **Stopped** on an old retained job removes the exemption; the next `ensure_db` prunes it like any other plain applied row
- Also deletes LinkedIn noise-title rows (`Jobs similar to…`, `New jobs match your preferences…`, `Job alert…`) — no host/source allow-list prune; non-LinkedIn/Jobindex/Danfoss ATS links are kept until age-out (intentional: Teamtailor/SAP/etc. survive; unrecognized/junk URLs also stick until the 90-day prune — growth/triage noise is accepted without a separate junk-host heuristic)
- Source backfill from `_provider_from_link` must **not** rewrite `IT-DAY Job Portal`, so portal sync rows keep that label instead of a link-derived provider (e.g. Teamtailor)
- Unrecognized ATS hosts (no named provider rule) fall through to the bare hostname — e.g. `"DSB's Job Portal"` → `"dsb.jobs.hr.cloud.sap"`; survival past prune does not preserve the original friendly label
