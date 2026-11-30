# ADR-0007: Self-introduction — no invented success prose; hard fail vs input-slice skip

Status: accepted

Supersedes: ADR-0006 S2

## Problem

Self-introduction Update and Generate can still present invented filler prose when a draft is empty after cleanup, which looks like a successful write. ADR-0006 S2’s model-failure row keeps saved text and shows an error, but it does not separate that hard fail from a missing or invalid **slice** of input (for example empty letter accents) where the write should continue on the remaining tiers. The user needs those two outcomes kept distinct, and never wants default success prose invented for a gap.

## Intent

Never invent success prose for Self-introduction. When the model or system leaves an unusable result and there was valid work to write from, hard-fail: keep the committed text (still absent if it was absent), show an error on that block, do not bump the last-generated date (still absent if it was absent), and ask the user to try again or get help fixing. When one input slice has no valid data, skip that slice, continue the Self-introduction write on the remaining tiers (CV and Have), allow a soft note, and do not invent text for the missing slice. Leave ADR-0006’s other Self-introduction and Reflection scenarios as they stand.

## Decision

1. **No invented success prose.** Self-introduction never fills an empty or unusable draft with default success wording. Gaps are not papered over with invented first-person filler.
2. **Hard fail (unusable result with valid work).** If Update or Generate yields an unusable Self-introduction result and usable work remains (usable CV and/or Have after any slice skips), the committed Self-introduction stays unchanged (still absent if it was absent), an error is shown on that block, the last-generated date stays unchanged (still absent if it was absent), and the user is asked to try again or get help fixing. Committed text and last-generated date may be absent or present going in.
3. **Input-slice skip (not a hard fail).** If a slice of input has no valid data (for example empty or invalid letter accents) while other Self-introduction tiers remain usable, omit that slice from the write, continue on the remaining tiers (CV and Have, plus prior committed text on Update), and optionally show a soft note that the slice was skipped. Do not invent prose for the skipped slice. Accept, date bump, diff, and Save follow the same spirit as ADR-0006 for a real successful draft.
4. **Unchanged from ADR-0006 S2 except as above.** Day-window Update vs full-corpus Generate, Want/feedback/raw-letters excluded, line-level diff before accept, Update gate (“Generate once first.”), Save-alone does not bump date, decline leaves committed text and date unchanged, and busy refuses a concurrent call on this block — all remain as ADR-0006 S2 stated them, except that hard fail and slice-skip follow this record, and inventing filler is ruled out.

## Consequences

**Alternative that lost:** Keep inventing a short default Self-introduction when the draft is empty after cleanup so the user always sees “success” prose. Or treat every empty accents feed as a hard fail that blocks the whole write even when CV and Have are usable. Or leave ADR-0006 S2’s single model-failure row as the only failure story and let cleanup invent text off-book.

**Why this wins:** Hard fail stays honest when the write truly cannot produce a usable Self-introduction from valid work, whether or not a prior commit and date already exist. Missing accents (or another empty/invalid slice) no longer blocks or fakes a person bootstrap built from CV and Have. Invented filler cannot masquerade as a successful Generate or Update.

**What this locks / rules out:**

- No default or filler success prose for Self-introduction under any Update/Generate path.
- Unusable result with usable CV and/or Have remaining → committed unchanged (still absent if absent); error on that block; last-generated date unchanged (still absent if absent); ask try again / help fix.
- Empty or invalid input slice → skip that slice; continue on remaining usable tiers; soft note allowed; do not invent for the missing slice.
- Does not reopen ADR-0006 S1, S3–S7 (label/chrome, credibility/prep, result contract, Reflection, report artifact, Voice boundaries).
- Does not change Reflection hard-fail behavior from ADR-0006 S5.

## Scenarios

### S1 — Self-introduction Update vs Generate: hard fail vs slice skip; no invented prose

The user runs Self-introduction Update or Generate. Missing or invalid data for one input slice is skipped and writing continues on remaining tiers. An unusable model or system result when valid work remained is a hard fail. Invented success prose is never used. Day-window Update, full-corpus Generate, accept/date/diff/Update-gate/busy/decline behave as ADR-0006 S2 except where this scenario’s matrix changes the Then.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Self-introduction has committed text and last-generated date D; CV, Have, Want, feedback, raw letters, and usable letter accents exist; some accents fall before D and some on or after D | User uses Self-introduction Update, reviews the line-level prior-vs-draft diff, and accepts via Self-introduction Save | Update input includes prior committed Self-introduction, full CV, all Have, and only letter accents with last-mod calendar day ≥ D, with preserve/minimal-edit instructions; Want, feedback, and raw letter bodies are not included as corpus sources; line-level diff shown before persist; after accept, committed Self-introduction equals accepted text and last-generated date is after D; known default/filler success prose string is not shown or saved; Reflection and voice committed texts unchanged |
| Conflict | Self-introduction has committed text; full Self-introduction corpus available (usable CV, Have, and applicable accents); last-generated date D may exist | User uses Self-introduction Generate, reviews the line-level prior-vs-draft diff, and accepts via Save | Generation input includes full CV, all Have, and all applicable letter accents (including before-D when D exists); Want, feedback, and raw letter bodies are not included as corpus sources; Update-style preserve/minimal-edit instructions for prior Self-introduction are not applied; line-level diff vs previously committed shown before persist; after accept, committed equals accepted and last-generated date is set/updated; known default/filler success prose string is not shown or saved; Reflection and voice unchanged |
| Empty | Self-introduction has committed text and last-generated date D; CV and Have are usable; letter accents are empty or invalid as a slice (Want, feedback, and raw letters may exist) | User uses Self-introduction Update, reviews the line-level prior-vs-draft diff, and accepts via Self-introduction Save | Letter-accents slice is omitted; Update input is prior committed Self-introduction, full CV, and all Have; Want, feedback, and raw letter bodies are not corpus sources; after accept, committed equals the accepted draft and last-generated date is after D; known default/filler success prose string is not shown or saved; Reflection and voice unchanged |
| Empty | CV and Have are usable; letter accents are empty or invalid as a slice (Want, feedback, and raw letters may exist); last-generated date D may be absent | User uses Self-introduction Generate, reviews the line-level prior-vs-draft diff, and accepts via Save | Letter-accents slice is omitted; Generation input is full CV and all Have with no preserve-prior of committed Self-introduction; Want, feedback, and raw letter bodies are not corpus sources; after accept, committed equals the accepted draft and last-generated date is set/updated; known default/filler success prose string is not shown or saved; Reflection and voice unchanged |
| Empty | Self-introduction has no last-generated date | User views Self-introduction chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |
| Empty | Self-introduction has last-generated date D; user edits the textarea then Saves without Update/Generate | User Saves Self-introduction | File updates to textarea contents; last-generated date remains D |
| Failure that matters | Usable Self-introduction work remains (usable CV and/or Have after any slice skips); committed Self-introduction and last-generated date D may be absent or present; Update or Generate yields an unusable Self-introduction result (including empty after cleanup) | User runs Self-introduction Update or Generate | Committed Self-introduction is unchanged (still absent if it was absent); error shown on that block; last-generated date is unchanged (still absent if it was absent); user is asked to try again or get help fixing; no invented success prose is shown or saved as a successful draft |
| Failure that matters | Committed Self-introduction exists | User uses Self-introduction Update or Generate and declines without accept | Committed Self-introduction unchanged; last-generated date unchanged |
| Failure that matters | Self-introduction Update or Generate is in progress | User starts another Update or Generate on Self-introduction | Concurrent request for Self-introduction is refused (observable busy/conflict for that block); other blocks’ chrome remain usable |
