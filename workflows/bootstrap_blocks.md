# spejder.workflows.bootstrap_blocks

Accepted scenarios: [ADR-0003](../docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md).

**Purpose:**
Editable bootstrap of Portrait (who-I-am), Reflection, and per-language voice cards with independent Update / Generate / Save / Copy. Spejder does not write cover letters; external AI does.

**Modules:**
- `bootstrap_blocks.py` — public facade (`prepare_update` / `prepare_generate` / persist / chrome / letter language / `display_block_text` / `save_cover_letter_text`)
- `bootstrap_blocks_store.py` — block files, last-generated sidecar meta, chrome state, per-block busy locks
- `bootstrap_blocks_prepare.py` — day-window corpus, mining strip, Update vs Generate prompts, LLM prepare

**Block ids:** `portrait`, `reflection`, `voice:<lang>` (English always + each non-empty optional translation source).

**Persistence:** texts as files beside `default_portrait_path` (`reflection.txt`, `voice_<lang>.txt`); last-generated calendar days in `bootstrap_blocks_meta.json`.

**Update vs Generate:** Update = prior text + since-day sources + preserve/minimal-edit; Generate = full corpus, no preserve-prior. Both return line-level `diff_html`. Accept bumps last-generated day; Save alone does not.

**Voice display / mining:**
- `display_block_text` — empty voice file → canonical sorry placeholder on page open / block GET (does not write the file; does not overwrite saved non-placeholder on model failure).
- Letter language: detection only; low-confidence/unknown excluded from all voice mining (no detector-down degraded include).
- Insufficient after strip = no letters or empty strip result — no character-count floor.
