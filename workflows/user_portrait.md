# spejder.workflows.user_portrait

Accepted scenarios: [ADR-0003](../docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md) (Portrait / Reflection / per-language voice bootstrap; Update vs Generate); [ADR-0004](../docs/adr/0004-portrait-panel-page-title-and-hidden-until-mode.md) (Portrait panel report heading and not-visible-until-Portrait-mode chrome). Companion seam: `spejder.workflows.bootstrap_blocks`.

**Purpose:**
Build, regenerate, and persist a user professional portrait from CV text, profile skills, applied jobs, cover letters, and stopped-interview feedback. Used for cover-letter context (future) and manual review in the dashboard Portrait panel (toolbar icon). ADR-0003 extends that panel into a flat stack of Portrait, Reflection, and voice cards with per-block Update / Generate / Save / Copy.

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
- CV input: `./CV` (`AppConfig.default_cv_path`) via `load_cv_text`

**GUI:**
- Portrait panel in `templates/dashboard.html` (opened via toolbar icon `#btn-portrait`, not the mode tab row): flat card stack for Portrait, Reflection, and voice languages (ADR-0003); main dashboard page heading stays the report heading (not a block label); panel starts and stays not visible until Portrait mode (ADR-0004)
- Unsaved draft or manual edits trigger a confirm when leaving the Portrait panel and a `beforeunload` prompt on page close/reload
- `GET /api/portrait` — committed who-I-am text (legacy)
- `GET /api/portrait/block?block_id=` — committed text for any bootstrap block
- `POST /api/portrait/update` / `/api/portrait/generate` — `{ block_id }`; sync LLM; returns `{ draft, committed, diff_html }` (does not write file); per-block busy → 409
- `POST /api/portrait/save` — `{ block_id, text, accept? }`; writes that block (accept bumps last-generated day)

**Context:**
Update preserves prior wording with a day window; Generate uses the full corpus from scratch. Draft is client-side until Save/accept. Dashboard embeds committed block texts on rebuild (textarea-safe embed). Concurrent Update/Generate on the same block is refused (409).

**Dependencies:**
- `spejder.config`, `spejder.core`, `spejder.db`, `spejder.llm`, `spejder.parsers.cv_parser`
