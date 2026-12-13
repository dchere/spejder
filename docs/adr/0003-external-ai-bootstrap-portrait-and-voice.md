# ADR-0003: Editable bootstrap of Portrait, Reflection, and per-language voice

Status: accepted

## Problem

When writing cover letters in an external AI chat, the user needs Spejder to supply who they are, how they reflect on interests and growth, and how they sound in each language they use — as editable text they can paste block by block. Today’s Portrait panel has a single regenerate path and no sibling Reflection or per-language voice cards with independent Update / Generate / Save / Copy, no day-based source window for actualize-vs-scratch, and no letter-language rules that detect language from letter text without inventing languages or silently overwriting saved content.

## Intent

Spejder supplies an editable bootstrap of English who-I-am (profile portrait), English Reflection (interests/growth), and voice per language (English plus each non-empty profile optional non-English language) for an external AI. The user chooses what to update, generate, save, and copy, block by block. Spejder does not write the cover letter and does not put a job description in any Copy artifact.

## Decision

1. **Same page, flat card stack.** All blocks live on the same page as today’s Portrait panel, as a flat stack of cards.
2. **Blocks.**
   - **Who-I-am (Portrait):** one English profile / who-I-am text block.
   - **Reflection:** one English interests/growth text block (valuable for the user; Copy remains for chrome consistency).
   - **Voice:** one voice block per language in the configured set = **English always** plus **each non-empty** profile optional non-English language slot. No empty-slot skeleton cards. No artificial hard cap of two optionals. No parallel language list.
3. **Independent chrome.** Each block has its own **Generate**, **Update**, **Save**, **Discard**, and **Copy** (identical chrome shape; chrome-shape listing superseded for living order/membership by ADR-0009). Portrait’s former single **Regenerate** is replaced by Update + Generate. Controls on one block never invoke another block’s chrome.
4. **Save and dirty.** Save is **disabled** when the textarea is empty or its contents equal the saved file contents; enabled Save is the dirty signal. Persist writes that block’s file. **Save alone does not bump** the block’s last-generated date.
5. **Copy.** Copy puts the **current textarea** contents on the clipboard (draft or saved — whatever is showing). No forced combined pack; no job description in Copy.
6. **Update vs Generate (prompt contract).**
   - **Update:** sends prior committed text plus sources in the since-day window with **preserve / minimal-edit** instructions; starts from existing text; shows a **line-level** red/green (git-style) diff vs prior committed before Save/accept.
   - **Generate:** uses the **full** available corpus for that block; starts **from scratch**; must **not** send preserve-prior / minimal-edit instructions for the prior committed text; still shows a **line-level** diff vs whatever was previously committed before Save/accept.
   - Two prompt modes only: Update and Generate (plain wording; no other mode names).
7. **Update enabled only after first Generate+accept.** Until that block has a successful Generate accepted (last-generated date set), **Update is disabled**, with short hint: “Generate once first.”
8. **Last-generated date.** Accept of Update or Generate bumps that block’s last-generated **date** (calendar-day granularity is enough). Decline leaves committed file text and date unchanged.
9. **Source windows (day-level).**
   - **Voice Update:** include cover letters whose job’s last-mod **calendar day** is ≥ that voice block’s last-generated day. No separate cover-letter-saved-at field. Re-including letters already seen on earlier days is OK.
   - **Portrait / Reflection Update:** **always** include full CV text; **always** all Have skills; **always** all Want skills; include feedback whose last-mod **calendar day** is ≥ that block’s last-generated day (duplicates OK). If cover letters are included in that block’s corpus, apply the same job last-mod day rule as voice.
   - **Generate** (any block): full applicable corpus, not limited by last-generated day.
10. **What “appeared” means for letters.** Corpus membership = any job with **non-empty** cover-letter text. The cover-letter field remains editable after save; **saving** that field bumps the job’s last-mod time used for the day window. Letter language is **detected from letter text** with Spejder’s existing checker — not manual labels, not assumed equal to job-description language. Letters outside the configured voice set do **not** create a new voice language. **Low-confidence or unknown** detection → **exclude** that letter from all voice mining (no unassigned UI).
11. **Voice empty vs insufficient (status, not body).** No character-count threshold. Insufficient = no letters in the applicable set for the action, or nothing usable after mining strip. The default/sorry “not enough data” text is a **status message** only — never the Voice textarea/body content, never persisted as that block’s content.
    - **Never generated / never attempted** Voice (no Generate or Update attempt yet for that block) → textarea/body stays **empty**. Do **not** pre-fill the apology into the body, and do **not** show the canonical sorry string in that block’s status on open. Page open shows committed file content only; never inject the apology into the body or into status on load for never-attempted / empty committed. Same empty default as Self-introduction / Reflection before a first attempt.
    - **Generate** with nothing usable → draft/body content **is empty** (not the sorry string), including when committed content was non-empty; empty content and the sorry string are not persisted as that block’s content. Status uses the canonical English string (same for all such voice blocks in v1):

    > Sorry — there isn’t enough data right now to say something specific.

    - **Update** (only when Update is enabled — last-generated date set) starts from the **base** (existing saved/committed content) and updates that. If it could not add or change anything → **keep content as it was** (base unchanged). Reflect “nothing added” / insufficiency in the **status** message (same string as above). OK that body content stays as it was when nothing useful to add or change.
    - Save stays **disabled** when content was not changed (existing dirty/empty Save rules). Block stays visible, editable, and copyable. Do not hide the block. Model failure is not this path (Decision 13): keep saved text; show error chrome/status — do not put the sorry string into the body.
12. **Mining exclusions.** When mining letters for voice, strip employer- and role-bound facts and contacts; keep reusable tone/structure/phrasing. Given fixture letters containing employer E, role fact R, and contact C, the draft must not contain E, R, or C.
13. **Busy and failure.** While a block’s LLM call is in progress, a concurrent Update/Generate for **that block only** is refused (observable busy/conflict for that block). On model failure: keep the saved file text; show an error on that block (status/error chrome, not body overwrite); do **not** bump last-generated date; do **not** write the sorry/insufficient string into the body or overwrite saved content with it.
14. **Persistence (product terms).** Long texts live as files alongside the existing Portrait file (who-I-am, reflection, voice per language). Last-generated dates live in the profile or a small sidecar.
15. **Who writes letters.** The external AI writes cover letters. Spejder may use a model only for on-purpose Update/Generate on these blocks — not to author the letter inside Spejder.

## Consequences

**Alternative that lost:** Keep a single Regenerate; force a combined Copy pack or JD in Copy; invent a parallel language list or empty-slot voice skeletons; use one conflated “regen” that both preserves prior text and re-reads the full corpus; bump last-generated date on every Save; hide empty voice blocks; invent languages from out-of-set or low-confidence letters; pre-fill Voice body with the sorry apology on first open or whenever Voice was never attempted; show the sorry string in that block’s status on never-attempted / empty committed open; put the sorry string into the Voice textarea/draft as content after insufficient Generate/Update; leave prior committed text visible after insufficient Generate instead of emptying the draft; persist empty or sorry-as-content; let Update replace the base with empty/sorry when nothing usable; overwrite saved voice body with the sorry string on model failure; add an in-Spejder letter writer.

**Why this wins:** A flat stack of Portrait, Reflection, and per-language voice cards with identical Generate / Update / Save / Discard / Copy (living membership/order per ADR-0009) matches how the user bootstraps an external chat. Update (day window + preserve) and Generate (full corpus, from scratch) are separable and testable. Day-level job last-mod avoids a new cover-letter-saved-at field while still bounding Update. Detection-only letter language, excluding low-confidence, prevents wrong bins. Never-attempted / empty committed Voice stays empty with no sorry in body or status on open. Insufficiency after Generate/Update is honest status chrome only: Generate body is empty even if committed was non-empty (no persist of empty/sorry-as-content); Update (when enabled) keeps the base when nothing useful to add; Save stays disabled when content is unchanged. Dirty Save, textarea Copy, busy-per-block, and failure-keeps-saved protect customization.

**What this locks / rules out:**

- Same page as Portrait panel; flat card stack; Portrait (EN who-I-am), Reflection (EN), Voice = EN + each non-empty optional slot; no empty-slot skeletons; no artificial 2-cap; no parallel language list.
- Each block: own Generate, Update, Save, Discard, Copy (living membership/order per ADR-0009); Regenerate replaced; no shared cross-block chrome; no forced combined Copy; no JD in Copy.
- Save disabled when empty or equals file; Save alone does not bump last-generated date; Copy = current textarea.
- Update disabled until first successful Generate+accept for that block; hint “Generate once first.”
- Update: prior text + since-day sources + preserve/minimal-edit instructions; Generate: full corpus, no preserve-prior instructions; both show line-level prior-vs-draft diff before Save; accept bumps last-generated **date**.
- Voice Update letters by job last-mod calendar day ≥ last-generated day; Portrait/Reflection Update always CV + all Have + all Want + day-filtered feedback; Generate = full corpus.
- Letter language from text only; low-confidence/unknown excluded from voice mining; out-of-set does not add a voice language; corpus = non-empty cover letter on a job.
- Never-attempted / empty committed Voice → empty textarea/body on open; canonical sorry string not in body and not shown in that block’s status; insufficient Generate → body is empty (including when committed was non-empty) + status message (canonical sorry string), empty/sorry-as-content not persisted; insufficient Update (date D set / Update enabled) → base body unchanged + same status message; Save disabled when content unchanged; no 200-char rule; no hide; model failure keeps saved body and uses error chrome/status (sorry string not written into body).
- Per-block busy refuses concurrent call for that block; model failure keeps saved text, shows error, no date bump.
- In-Spejder cover letter writer out of scope.

## Scenarios

### S1 — Flat card stack, labels, independent chrome

Status: superseded by ADR-0006 S1

The user opens the Portrait page and sees Portrait (who-I-am), Reflection, and a voice card per configured language (English + each non-empty optional). Each card has Update, Generate, Save, and Copy. Copy uses the current textarea; Save enables only when dirty.

### S2 — Voice Update vs Generate

The user runs voice L’s Update (since-day letters + preserve prior) or Generate (full letter corpus, no preserve-prior instructions), reviews a line-level diff, Saves to accept, and may Copy. Portrait/Reflection chrome is not invoked.

### S3 — Portrait (who-I-am) Update vs Generate

Status: superseded by ADR-0006 S2

The user runs Portrait Update (always CV + all Have + all Want + day-filtered feedback; preserve prior) or Generate (full Portrait corpus, no preserve-prior), reviews a line-level diff, and Saves. Voice/Reflection chrome is not invoked.

### S4 — Reflection Update vs Generate; chrome independence

Status: superseded by ADR-0006 S5

The user runs Reflection Update or Generate with the same dual-mode contract as Portrait for Reflection’s corpus rules (always CV + all Have + all Want + day-filtered feedback on Update; full corpus on Generate). Other blocks are unaffected. Copy remains available for consistency.

### S5 — Voice languages, letter detection, empty vs insufficient (status)

Voice cards track non-empty optional slots. Letter language from detection only; low-confidence/unknown excluded; out-of-set does not add languages. Never generated / never attempted, or empty committed on open → empty textarea/body; canonical sorry string not in body and not shown in status. Insufficient Generate → body is empty (including when committed was non-empty); status shows the canonical sorry string; empty/sorry-as-content not persisted; Save disabled. Insufficient Update (date D set) → prior committed body preserved; status shows the same string; Save disabled. Block stays usable.

### S6 — Mining strips employer-bound content

Update or Generate for voice L from letters containing E, R, C yields a draft without E, R, or C; insufficient after strip does not invent style from E/R/C — body follows Decision 11 (Generate → empty content; Update → keep base) and the sorry string appears only as status.

### S7 — Day windows, date bump, Update gate, busy, failure

Update filters by calendar day; Generate uses full corpus; accept bumps last-generated date; Save alone does not; Update disabled until first Generate+accept; concurrent call on a busy block is refused; model failure keeps saved text and does not bump date.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | English and one non-empty optional L are configured; Portrait, Reflection, and voice files may be empty or filled | User opens the Portrait page | Flat card stack shows Portrait (who-I-am), Reflection, English voice, and L voice; each voice heading/label identifies its language; Portrait and Reflection are not labeled as voice-language blocks; each card shows Update, Generate, Save, and Copy |
| Empty | Three optional slots exist; only two are non-empty | User opens the Portrait page | Voice cards = English + those two non-empty optionals only (no empty-slot skeleton) |
| Conflict | Three optional slots exist; all three are non-empty | User opens the Portrait page | Voice cards = English + those three optionals (no artificial hard cap of two) |
| Conflict | Portrait textarea equals saved file; voice L textarea differs from its file | User views Save on each card | Portrait Save is disabled; voice L Save is enabled (dirty); Copy on either card copies that card’s current textarea contents |
| Failure that matters | Portrait textarea is empty | User views Portrait Save | Portrait Save is disabled |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Voice L has committed text and last-generated date D; Portrait committed text exists | User uses voice L’s Update, reviews the **line-level** prior-vs-draft diff, optionally edits, accepts via voice L’s Save, then Copies | Update input includes prior committed voice and only letters whose job last-mod calendar day is ≥ D, with preserve/minimal-edit instructions applied; **line-level** diff is shown before persist; after accept, committed voice equals accepted text and last-generated date is after D; Copy yields current textarea; Portrait committed text and chrome are unchanged |
| Conflict | Voice L has committed text; last-generated date D may exist; letters saved on jobs with last-mod before and after D | User uses voice L’s Generate, reviews the **line-level** prior-vs-draft diff, and accepts via Save | Generation input includes all jobs with non-empty cover letters for L (full corpus, including before-D when D exists); Update-style preserve/minimal-edit instructions for prior committed voice are not applied; **line-level** diff vs previously committed is shown before persist; after accept, committed voice equals accepted text and last-generated date is set/updated |
| Failure that matters | Committed voice for L exists (including user-customized text) | User uses voice L’s Update or Generate and declines without Save/accept | Committed voice file for L is unchanged; last-generated date for L is unchanged; Portrait unchanged |
| Empty | Voice L has no last-generated date (never successfully Generate+accepted) | User views voice L’s chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Portrait has committed text and last-generated date D; voice L committed text exists | User uses Portrait Update, reviews the **line-level** prior-vs-draft diff, and accepts via Portrait Save | Update input includes prior committed Portrait, full CV text, all Have skills, all Want skills, and only feedback (and letters if in corpus) with last-mod calendar day ≥ D, with preserve/minimal-edit instructions; **line-level** diff shown before persist; after accept, committed Portrait equals accepted text and last-generated date is after D; voice L unchanged |
| Conflict | Portrait has committed text; full Portrait corpus available; last-generated date D may exist | User uses Portrait Generate, reviews the **line-level** prior-vs-draft diff, and accepts via Save | Generation input includes the full available Portrait corpus; Update-style preserve/minimal-edit instructions for prior committed Portrait are not applied; **line-level** diff vs previously committed shown before persist; after accept, committed Portrait equals accepted text and last-generated date is set/updated; voice L unchanged |
| Failure that matters | Committed Portrait exists | User uses Portrait Update or Generate and declines without accept | Committed Portrait file unchanged; last-generated date unchanged |
| Empty | Portrait has no last-generated date | User views Portrait chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Reflection has committed text and last-generated date D | User uses Reflection Update, reviews the **line-level** prior-vs-draft diff, and accepts via Reflection Save | Update input includes prior committed Reflection, full CV, all Have skills, all Want skills, and day-filtered feedback (≥ D), with preserve/minimal-edit instructions; the **line-level** prior-vs-draft diff is shown before persist; after accept, committed Reflection equals accepted text and last-generated date is after D; Portrait and voice files unchanged |
| Conflict | Reflection has committed text and full Reflection corpus | User uses Reflection Generate, reviews the **line-level** prior-vs-draft diff, and accepts via Save | Generation input includes the full Reflection corpus; Update-style preserve/minimal-edit instructions for prior Reflection are not applied; **line-level** diff shown before persist; after accept, committed Reflection equals accepted text and last-generated date is set/updated; Portrait and voice unchanged |
| Empty | Reflection has no last-generated date | User views Reflection chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |
| Conflict | Distinct committed voice texts exist for L1 and L2 | User uses L1’s Update or Generate and accepts via L1’s Save | Only L1 committed voice updates; L2 unchanged; L2’s Update/Generate/Save/Copy not invoked |
| Failure that matters | Distinct committed voice for L1 and L2 | User uses L1’s Update or Generate and declines | L1 and L2 committed voice unchanged |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Empty | L is configured; committed Voice L content is empty (including never generated / never attempted — no Generate or Update attempt yet for that block) | User opens the Portrait page | Voice block for L is visible; textarea/body content is empty; the status string “Sorry — there isn’t enough data right now to say something specific.” is not present as body/textarea content and is not shown in that block’s status; editable; that block’s Copy copies the current (empty) textarea; Save is disabled |
| Empty | L is configured; applicable letter set for Generate is empty or yields nothing usable after strip; committed Voice L may be empty or non-empty; last-generated date may be absent or present | User completes Generate for voice L that yields insufficient voice | Textarea/draft **body content is empty** (not the sorry string), including when committed content was non-empty; status message shows “Sorry — there isn’t enough data right now to say something specific.”; empty body and sorry-as-content are not persisted as committed content; last-generated date is unchanged; Save is disabled; block remains visible/editable; Copy copies the current (empty) textarea |
| Conflict | L is configured; committed Voice L base content is B (non-empty); last-generated date D is set (Update enabled); applicable letter set for Update is empty or yields nothing usable after strip | User completes Update for voice L that yields insufficient voice (nothing useful to add or change) | Textarea/body content remains **B** (base unchanged; not replaced by empty or by the sorry string); status message shows “Sorry — there isn’t enough data right now to say something specific.”; committed content remains B; last-generated date remains D; Save is disabled; block remains visible/editable; Copy copies B |
| Success | Job description language is A; letter text detects as configured B; A ≠ B | Letter language is determined for voice mining | Letter is treated as B, not A |
| Failure that matters | Cover letters exist | User looks for or attempts a manual per-letter language label | No manual per-letter language label is available |
| Conflict | Letter text is out-of-set, or detection is low-confidence/unknown | Voice languages / mining considered | No new voice language is added; that letter is excluded from all voice mining; page shows only English + non-empty configured optionals |

### S6

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Past letters for configured L contain employer E, role fact R, contact C, plus reusable phrasing | User uses voice L’s Update or Generate and reviews the draft before persist | Draft **body** text does not contain E, R, or C |
| Empty | Same letters; after strip nothing usable remains; committed Voice L may be empty or non-empty | User uses voice L’s Generate | Draft/body content is empty (not the sorry string), including when committed content was non-empty, and does not contain E, R, or C; status message shows “Sorry — there isn’t enough data right now to say something specific.”; empty/sorry-as-content not persisted; last-generated date unchanged; Save disabled; block remains visible/editable/copyable |
| Conflict | Same letters; after strip nothing usable remains; committed Voice L base content is B; last-generated date D is set (Update enabled) | User uses voice L’s Update | Body content remains B and does not contain invented E/R/C style; status message shows “Sorry — there isn’t enough data right now to say something specific.”; last-generated date remains D; Save disabled; block remains visible/editable/copyable |

### S7

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Voice L has last-generated date D; committed voice exists; one letter’s job last-mod day is before D and another’s is on or after D | User uses voice L’s Update | Update input includes prior committed voice and only the on-or-after-D letter(s) as new letter sources; the before-D letter is not included as a new source; preserve/minimal-edit instructions are applied |
| Conflict | Same letters and date D | User uses voice L’s Generate and accepts | Generation input includes all non-empty cover letters for L (including before-D); Update-style preserve/minimal-edit instructions are not applied; **line-level** diff shown before persist; after accept, committed equals accepted and last-generated date is after D |
| Conflict | Voice L has last-generated date D; a letter for L was last saved on a job whose last-mod day is before D | User edits that cover letter and saves it (bumping the job’s last-mod to a calendar day ≥ D), then uses voice L’s Update | That letter is included as an Update letter source |
| Empty | Voice L has last-generated date D; user edits textarea then Saves without Update/Generate | User Saves voice L | File updates to textarea contents; last-generated date remains D |
| Failure that matters | Voice L Update or Generate is in progress | User starts another Update or Generate on voice L | Concurrent request for voice L is refused (observable busy/conflict for that block); other blocks’ chrome remain usable |
| Second try | Committed voice for L is saved text; last-generated date D | User runs Update or Generate and the model fails | Saved voice file for L is unchanged; the sorry/insufficient string is not written into the body; error shown on that block (status/error chrome); last-generated date remains D |
