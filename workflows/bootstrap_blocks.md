# spejder.workflows.bootstrap_blocks

Accepted scenarios: [ADR-0009](../docs/adr/0009-portrait-bootstrap-chrome-order-hint-and-shared-status.md) (card chrome order, Update-gate hint medium, shared end-of-row status; supersedes ADR-0006 S1); [ADR-0006](../docs/adr/0006-self-introduction-and-reflection.md) (remaining Self-introduction and Reflection; S1 superseded by ADR-0009 S1); [ADR-0007](../docs/adr/0007-self-introduction-no-filler-hard-fail-vs-slice-skip.md) (Self-introduction Update/Generate: no invented filler; hard-fail vs input-slice skip; context-fit: hard-bound accents, mine when large, drop if still oversize; hard-fail cues); [ADR-0008](../docs/adr/0008-reflection-no-invented-bucket-hard-fail-vs-slice-skip.md) (Reflection Update/Generate: no invented interest bucket; hard-fail vs input-slice skip); [ADR-0003](../docs/adr/0003-external-ai-bootstrap-portrait-and-voice.md) (remaining voice scenarios).

**Purpose:**
Editable bootstrap of Self-introduction, Reflection, and per-language voice cards with independent Generate · Update · Save · Copy (chrome presentation per ADR-0009). Spejder does not write cover letters; external AI does.

**Modules:**
- `bootstrap_blocks.py` — public facade (`prepare_update` / `prepare_generate` / persist / chrome / letter language / `display_block_text` / `save_cover_letter_text`)
- `bootstrap_blocks_store.py` — block files, last-generated sidecar meta, chrome state, per-block busy locks; Reflection accept persists pending or heading-derived report only (never invents `general`)
- `bootstrap_blocks_prepare.py` — day-window corpus, mining strip, Update vs Generate prompts, LLM prepare; Reflection hard-fail / insufficient errors; Self-introduction wires ADR-0007 S2 context fit before the final write
- `bootstrap_blocks_si_context_fit.py` — ADR-0007 S2: hard-bound accent feed before final write; mine when large; drop if still oversize; refuse with letter-history/`n_ctx` or shorten-CV cues when accents are at zero and remaining CV+Have(+prior) still will not fit (same matched cues on preflight or post-model overflow after drop); soft note for hard-bound/mine/drop; never trim CV/Have; never mutate profile

**Block ids:** `portrait`, `reflection`, `voice:<lang>` (English always + each non-empty optional translation source).

**Persistence:** texts as files beside `default_portrait_path` (`reflection.txt`, `voice_<lang>.txt`); last-generated calendar days in `bootstrap_blocks_meta.json`.

**Reflection technical report:** sibling text artifact `reflection_report.txt` beside those block files (same directory as the portrait path). Not stored in the database; not shown on the Portrait UI; write-input only for later Reflection Update/Generate; Copy uses the visible Reflection textarea, never this report. Save alone does not rewrite the report.

**Update vs Generate:**
- **Self-introduction:** Update = prior text + full CV + all Have + day-filtered processed letter accents + preserve/minimal-edit; Generate = full CV + all Have + all accents, no preserve-prior. Want/feedback/raw letters are not corpus. Never invent filler prose. Empty/invalid accents slice is skipped (write continues on CV/Have); empty/heading-only or model/system failure after usable work hard-fails (saved text + date unchanged; try-again / help-fix cue). Context fit (ADR-0007 S2): when accents dominate or the prepared input would not fit `n_ctx` with completion room, hard-bound accents before the final write (mine when large); drop accents if still oversize; keep full CV+Have; soft note for hard-bound/mine/drop. If a real-tokenizer overflow hits while accents remain and leftover CV+Have still fits, drop accents and retry the write — do not Decision-6-refuse. Refuse with matched cues only when accents are already at zero and remaining input still will not fit (letter history/`n_ctx` when CV empty; shorten CV when CV is the leftover bulk); no profile mutation.
- **Reflection:** Generate = full recount (Want + feedback + applied-position analysis) into a new technical report, then structured visible text from that report; Update = prior report + delta since last accept, then visible from the updated report. Not the old shared CV+Have+Want+feedback path. Visible Copy is never the report. Never invent a synthetic interest bucket (including `general` / `## general`) or success prose on prepare or accept/persist. Empty/invalid Want, feedback, or applied-position slice is skipped (write continues on remaining slices + prior report on Update). All three slices empty or invalid (no interest signals) → insufficient/skip error (not accept-ready; committed Reflection, prior report, and last-generated date unchanged; no synthetic report). Empty-after-cleanup or model/system failure with usable corpus remaining → hard-fail (same unchanged commit/report/date; try-again / help-fix cue). Accept requires a real pending or heading-derived report; refuse otherwise (no invent, no date bump; pending left staged for retry).
- Both return line-level `diff_html`. Accept bumps last-generated day; Save alone does not (and does not rewrite the Reflection report).

**Voice display / mining:**
- `display_block_text` — empty voice file → canonical sorry placeholder on page open / block GET (does not write the file; does not overwrite saved non-placeholder on model failure).
- Letter language: detection only; low-confidence/unknown excluded from all voice mining (no detector-down degraded include).
- Insufficient after strip = no letters or empty strip result — no character-count floor.
