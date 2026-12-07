# spejder.workflows.user_portrait

Accepted scenarios: [ADR-0010](../docs/adr/0010-portrait-bootstrap-generate-progress-phases-and-eta.md) (Generate/Update live progress phases + soft ETA via polled progress-status into shared status after Copy); [ADR-0009](../docs/adr/0009-portrait-bootstrap-chrome-order-hint-and-shared-status.md) (bootstrap card chrome: Generate · Update · Save · Copy; Update-gate hint medium; shared end-of-row status; supersedes ADR-0006 S1); [ADR-0006](../docs/adr/0006-self-introduction-and-reflection.md) (remaining Self-introduction / Reflection corpora, prep, report artifact; S1 superseded by ADR-0009 S1; S8 Empty: empty/missing/unusable CV of any kind → omit CV slice when Have remains; soft note PDF-skip only / not required for plain text; existing `.pdf` + missing PDF tooling → omit CV, continue with Have, cue that PDF tooling is missing; no invent/OCR; accept-ready draft may be saved; S8 Failure: same unusable CV + no Have → refuse; committed text/date unchanged; clear block error; existing `.pdf` + missing PDF tooling + no Have → refuse with block error that PDF tooling is missing; absent/non-file `.pdf` path stays Failure A — no tooling cue; no invent/OCR); [ADR-0007](../docs/adr/0007-self-introduction-no-filler-hard-fail-vs-slice-skip.md) (Self-introduction Update/Generate: no filler; hard-fail vs input-slice skip; context-fit: hard-bound accents, mine when large, drop if still oversize; hard-fail cues); [ADR-0008](../docs/adr/0008-reflection-no-invented-bucket-hard-fail-vs-slice-skip.md) (Reflection Update/Generate: no invented interest bucket; hard-fail vs input-slice skip); [ADR-0003](../docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md) (remaining per-language voice bootstrap; Update vs Generate); [ADR-0004](../docs/adr/0004-portrait-panel-page-title-and-hidden-until-mode.md) (Portrait panel report heading and not-visible-until-Portrait-mode chrome). Companion seam: `spejder.workflows.bootstrap_blocks`.

**Purpose:**
Build, regenerate, and persist Self-introduction and Reflection (plus voice) for the dashboard Portrait panel (toolbar icon). Flat card stack with per-block Generate · Update · Save · Copy (order, Update-gate hint medium, and shared end-of-row status per ADR-0009); Self-introduction and Reflection corpora per remaining ADR-0006 scenarios; voice per remaining ADR-0003 scenarios; panel chrome per ADR-0004.

**API:**
- `portrait_file_path(profile)` / `cv_file_path(profile)` — resolved paths via `resolve_user_path`
- `load_portrait(path)` / `save_portrait(path, text)` — read committed text; atomic write
- `embed_portrait_for_textarea(text)` — neutralize `</textarea` breakout for static HTML embed; preserves `&`, `<`, etc.
- `collect_portrait_context(db_path, profile, cv_path=None)` — plain-text input block for LLM (budget: `max_input_chars`); job skills loaded in one batch via `get_job_skills_filtered_for_jobs` (same whitelist → blocked → bad-cloud gate as extract); at most 50 most recently updated applied jobs; skill sections are `SKILLS I HAVE`, `SKILLS TO LEARN`, and `SKILLS NOT FOR ME` (`unwanted_skills`)
- `portrait_has_context(db_path, profile, cv_path=None)` — true when CV, `user_skills`, `missing_skills_suggestions`, `unwanted_skills`, or applied jobs exist
- `build_portrait_prompt(current_portrait, context)` — minimal-change regeneration prompt
- `generate_portrait_draft(llm, db_path, profile, current_portrait="", cv_path=None)` — LLM call (`portrait_max_tokens`)
- `render_portrait_diff_html(old, new)` — line-level git-style diff HTML

**Persistence:**
- Default file: `./portrait.txt` (`AppConfig.default_portrait_path`) at workspace root
- CV input: `./CV` (`AppConfig.default_cv_path`) via `load_cv_text` (plain text or PDF text layer; empty/missing/unusable CV of any kind yields omitted/empty CV slice — Self-introduction prepare continues on Have per ADR-0006 S8 Empty when Have is usable; soft note allowed for an existing `.pdf` that was read with no usable text layer, not required for plain text or absent/non-file `.pdf` paths; existing `.pdf` + missing PDF tooling → omit CV, continue with Have, soft-note cue that PDF tooling is missing — Empty B; no invented CV / no OCR as CV; accept-ready draft may be saved; same unusable CV + no Have → refuse Generate/Update per ADR-0006 S8 Failure A with clear block error; existing `.pdf` + missing PDF tooling + no Have → refuse with block error that PDF tooling is missing — Failure B; absent/non-file `.pdf` path stays Empty A / Failure A — no tooling cue; committed Self-introduction text and last-generated date unchanged)

**GUI:**
- Portrait panel in `templates/dashboard.html` (opened via toolbar icon `#btn-portrait`, not the mode tab row): flat card stack for Self-introduction, Reflection, and voice languages (ADR-0009 chrome; remaining ADR-0006 / ADR-0003); main dashboard page heading stays the report heading (not a block label); panel starts and stays not visible until Portrait mode (ADR-0004)
- Unsaved draft or manual edits trigger a confirm when leaving the Portrait panel and a `beforeunload` prompt on page close/reload
- `GET /api/portrait` — committed who-I-am text (legacy)
- `GET /api/portrait/block?block_id=` — committed text for any bootstrap block
- `GET /api/portrait/progress-status?block_id=` — ADR-0010 polled progress (in progress, phase, soft ETA when measurable, shared-status chrome text); idle when not busy
- `POST /api/portrait/update` / `/api/portrait/generate` — `{ block_id }`; sync LLM; returns `{ draft, committed, diff_html }` and forwards prepare `soft_note` on success when present (does not write file); per-block busy → 409; client polls progress-status while the request runs. Dashboard puts `soft_note` into shared `.block-status` (alone or combined with “Review draft…”); `softNote` stays in block state until Save/accept clears it (draftPending compose or alone). Failure paths stay error-only (unchanged)
- `POST /api/portrait/save` — `{ block_id, text, accept? }`; writes that block; `accept=true` bumps last-generated day; Reflection accept without a real technical report → **400** (no synthetic `general` report, no date bump; pending report left staged for retry)

**Context:**
Update preserves prior wording with a day window; Generate uses the full corpus from scratch. Draft is client-side until Save/accept. Dashboard embeds committed block texts on rebuild (textarea-safe embed). Concurrent Update/Generate on the same block is refused (409). Reflection Update/Generate never invent a synthetic interest bucket on prepare or accept: all Want/feedback/applied slices empty or invalid → insufficient/skip (API `ok: false`, not accept-ready); unusable model/system result with usable corpus remaining → hard-fail (try again / help fix); committed Reflection, prior report, and last-generated date stay unchanged on those outcomes.

**Dependencies:**
- `spejder.config`, `spejder.core`, `spejder.db`, `spejder.llm`, `spejder.parsers.cv_parser`
