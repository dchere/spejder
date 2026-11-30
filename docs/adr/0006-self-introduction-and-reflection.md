# ADR-0006: Self-introduction and Reflection corpora, prep, and artifacts

Status: accepted

Supersedes: ADR-0003 S1, ADR-0003 S3, ADR-0003 S4

## Problem

The Portrait panel’s who-I-am block and Reflection block still follow ADR-0003’s shared “CV + Have + Want + feedback” Update window and a Portrait label that does not match how the user bootstraps an external cover-letter chat. Who-I-am needs maximum-wide first-person prose from CV, Have, and processed letter accents (not Want or feedback), with credibility rules and paste-safe Copy. Self-introduction Generate can still emit a delimiter-joined stack of near-identical letter fragments (mixed languages, mid-word scrub holes) instead of one English first-person free-prose draft — letter prep must translate each letter into English first, then merge those English letters into one meta-cover letter, then scrub before the write (not merge-then-translate), and must hard-fail when that prep leaves nothing usable rather than invent a short CV/Have-only Self-introduction as an accent-prep fallback. Reflection needs its own corpus (Want, feedback, applied-position analysis), a hidden technical report that drives Update deltas and visible structure, and chrome parity Copy that is not the main purpose. Voice letter-tone rules must stay untouched.

## Intent

Rename and redefine the who-I-am card as Self-introduction: English first-person free prose for pasting into an external AI as cover-letter bootstrap context — Spejder is not the letter writer. Keep Reflection as a mainly-for-the-user structured recount whose Generate/Update are driven by a persisted technical analysis report (not shown in the UI, never Copy). Same card-stack chrome as today; Voice and ADR-0004 panel chrome stay as already accepted.

## Decision

1. **Same stack, new Self-introduction label.** Blocks remain on the Portrait panel as a flat card stack with the same Update / Generate / Save / Copy chrome shape. The former Portrait / who-I-am card is titled **Self-introduction**. **Reflection** keeps that name. Voice cards and Voice scenarios that still hold are unchanged. ADR-0004 page-title and hidden-until-Portrait-mode chrome is unchanged.
2. **Self-introduction purpose and shape.** English, first-person, free prose; usable as chat context; maximum-wide for any position; no role-conditioned sections. Purpose: paste into an external AI to bootstrap a cover letter. Spejder does not write the letter.
3. **Self-introduction corpus.** CV text, Have skills, and **processed letter accents** only. Not Want skills. Not feedback. Not raw cover-letter text as the accent feed.
4. **Self-introduction credibility.** CV and Have outrank letter accents. When they conflict, prefer CV/Have.
5. **Self-introduction letter prep (ordered).** Build the processed letter-accent feed in this fixed order, then hand that feed to the write (ADR-0007 still owns accent hard-bound / mine / drop for context fit, and no invented filler):
   1. **Translate per letter first.** For each applicable cover letter: detect its language. If it is one of the configured translation source languages, translate that letter into English. Otherwise treat it as English. Prefer translating configured-source-language letters in over dropping them. Prep quality need not be polished; this is raw accent feed.
   2. **Then merge one-by-one into a meta-cover letter.** Fold each English (or translated-to-English) letter into a running meta-cover letter. Merge removes **common phrase accumulation** (dedupe repeated stock phrases) but **keeps unique constructions**.
   3. **Then clean/scrub.** After the meta-cover letter is synthesized, scrub so it is ready as Self-introduction prompt source: strip contacts, employer, and role with **no mid-word holes** inside unrelated words; no delimiter dump of near-identical fragments. Strip contacts from the prep feed and from the final text. Strip employer and contact from the final Copy. Prep may use role or employer only as a clue, then fold into wide general themes. Keep stated and implied person-truths. Drop job-bound biography from Copy.
   The final Self-introduction draft must be English first-person free prose — **not** a delimiter-joined dump of near-identical accent fragments, and **not** an endless repeat of one opening line.
   **Meta-cover persistence for Update:** Spejder may store the synthesized meta-cover letter (typically after scrub) as a hidden text artifact beside other generated artifacts — same spirit as Reflection’s technical analysis report: not shown in the UI, available as write-input for later Update, never what Copy places on the clipboard.
   **Residual hard fail:** when non-empty cover-letter text was present on applicable jobs before prep and translate, merge, and scrub leave nothing usable for the accent feed, refuse the whole Update/Generate even if CV and Have are usable — do not invent, return, or save a short CV/Have-only Self-introduction as an accent-prep fallback. True absence — no non-empty cover-letter text on applicable jobs before letter-accent prep starts — stays ADR-0007’s Empty input-slice skip (continue on CV and Have).
6. **Self-introduction result contract (in the prompt).** Must state purpose, width, exclusions, credibility, first person, free prose, and a soft “usable as chat context” cue. No hard word count.
7. **Self-introduction Update vs Generate (day-window spirit).** Same dual modes and accept/date/diff/Update-gate spirit as ADR-0003 for this block: Update sends prior committed Self-introduction plus sources in the since-day window with preserve / minimal-edit; Generate uses the full applicable Self-introduction corpus from scratch (no preserve-prior). Always include full CV and all Have on Update and on Generate — never trim, summarize, or omit them for fit. Day-filter **letter accents** on Update by that block’s last-generated calendar day; Generate includes all applicable accents when they fit with room for the usual completion budget. When the accent feed would prevent that fit, it is hard-bounded before the final write (and mined when large), then omitted if still oversize; CV and Have stay mandatory and full. Spejder must not silently change the profile (including model context size) to force a fit. Accept bumps last-generated date; Save alone does not; Update disabled until first successful Generate+accept (“Generate once first.”); decline leaves committed text and date unchanged; busy refuses a concurrent call on this block; model failure keeps saved text, shows error, no date bump.
8. **Reflection purpose.** Mainly for the user. Copy exists for chrome parity only.
9. **Reflection corpus.** Want skills, feedback, and applied-position analysis. Not the Self-introduction corpus rules.
10. **Reflection prep and report.** Prep builds a **technical analysis report** with counts. Generate = full recount from the applicable corpus into a new report, then visible Reflection from that report. Update = prior report plus delta since last successful accept (status re-entry is OK and low noise), then visible Reflection from the updated report. The report is persisted as a text artifact beside other generated artifacts (not in the database). It is not shown in the UI. It is write-input only. It is never what Copy places on the clipboard.
11. **Visible Reflection.** Structured text with variable interest-area parts. Counts in the report drive ranging, structure, and analysis of the visible text — not a raw tally dump on the card. A visual chart is out of scope for this ADR.
12. **Reflection Update vs Generate chrome.** Same Update / Generate / Save / Copy shape, line-level prior-vs-draft diff before accept, Update gate, date bump on accept, Save-alone does not bump, busy-per-block, and failure-keeps-saved as for Self-introduction. Update/Generate for Reflection do not invoke Self-introduction or Voice chrome.
13. **Voice boundary (short).** Self-introduction letter-accent prep is not Voice tone mining. Reflection applied-position analysis is not Voice. This ADR does not rewrite Voice.

## Consequences

**Alternative that lost:** Keep ADR-0003’s Portrait label and shared Portrait/Reflection corpus (always CV + Have + Want + day-filtered feedback, optional raw letters). Or split Self-introduction and Reflection into two ADRs. Or put the Reflection report in the database / on the card / on Copy. Or condition Self-introduction sections on a target role. Or fold letter-accent prep into Voice mining rules. Or feed Self-introduction from lightly scrubbed letters joined with delimiters (near-identical fragment stacks, mixed languages, mid-word scrub holes). Or **merge letters first, then translate** the merged blob (harder for translation models; forces extra dedupe after translation). Or drop configured-source-language letters instead of translating them in. Or invent a short CV/Have-only Self-introduction when translate+merge+scrub leaves no usable accent feed.

**Why this wins:** One ADR covers both cards that change together on the same stack while leaving Voice and ADR-0004 alone. Self-introduction becomes a paste-safe, maximum-wide person bootstrap with explicit credibility and prep exclusions. Letter-accent prep translates each letter into English first (or treats it as English), then merges those English letters one-by-one into a meta-cover letter (strip repeated stock phrases; keep unique constructions), then scrubs without punching holes in unrelated words or dumping delimiters — so Generate yields English first-person free prose instead of a mixed-language delimiter dump of repeats. Translating before merge is easier for translation models and avoids a second dedupe pass after a multilingual merge. When non-empty cover letters were present before prep and that prep empties the accent feed, Spejder refuses the whole Update/Generate even if CV and Have are usable — no CV/Have-only success draft; no non-empty cover-letter text before prep remains ADR-0007’s Empty slice-skip. A stored meta-cover letter (when kept) gives Update the same hidden-artifact spirit as Reflection’s technical report. ADR-0007 still owns fit hard-bound/mine/drop and no invented filler after a usable prep feed. Reflection becomes user-facing structure driven by a hidden countable report, so Update can be prior+delta instead of a second full CV/Have/Want path. Chrome stays familiar; Copy on Reflection stays parity-only.

**What this locks / rules out:**

- Card title **Self-introduction** (not Portrait / who-I-am); Reflection name unchanged; same flat stack and per-card Update / Generate / Save / Copy; Reflection Copy is parity only.
- Self-introduction: English first-person free prose; maximum-wide; no role-conditioned sections; Spejder is not the letter writer; Copy has no employer/contact and no job-bound biography; final draft is not a delimiter-joined accent dump or an endless repeat of one opening line.
- Self-introduction corpus = CV + Have + processed letter accents only; never Want, feedback, or raw letters as the accent feed; CV/Have win conflicts with accents.
- Letter-accent prep order: per letter, detect language → translate into English when it is a configured translation source language, else treat as English (prefer translate-in over drop; raw feed quality OK) → merge each English letter one-by-one into a running meta-cover letter (remove common phrase accumulation; keep unique constructions) → clean/scrub the synthesized meta-cover letter for Self-introduction prompt use (contacts/employer/role stripped with no mid-word holes in unrelated words; no delimiter dump). Merge-then-translate is ruled out.
- Spejder may persist the synthesized meta-cover letter (typically after scrub) as a hidden text artifact for later Update — not shown in the UI, write-input only, never Copy — same spirit as Reflection’s technical report.
- Non-empty cover-letter text present on applicable jobs before prep and translate+merge+scrub leave nothing usable for the accent feed → refuse the whole Update/Generate even if CV and Have are usable; no accept-ready draft; committed Self-introduction and last-generated date unchanged (each still absent if absent); block error; no CV/Have-only Self-introduction returned or saved. No non-empty cover-letter text on applicable jobs before letter-accent prep starts → ADR-0007 Empty input-slice skip (continue on CV/Have), not this hard fail.
- After a usable accent feed from this prep, ADR-0007 still applies: accent feed hard-bound / mine / drop for context fit; no invented filler.
- Self-introduction prompt must carry purpose, width, exclusions, credibility, first person, free prose, soft chat-context cue; no hard word count.
- Self-introduction day-window: always full CV + all Have (never trimmed/summarized/omitted for fit); accents day-filtered on Update; full accents on Generate when they fit; accent feed hard-bounded before the final write (and mined when large), then omitted if still oversize; no silent profile mutation to enlarge context; ADR-0003 accept/date/diff/Update-gate/busy/failure spirit for this block.
- Reflection corpus = Want + feedback + applied-position analysis; Generate = full recount; Update = prior report + delta; report is a sibling text artifact, not DB, not UI, write-input only, never Copy.
- Visible Reflection is structured text shaped by report counts; not a raw tally dump; visual chart out of scope.
- Voice scenarios and mining rules unchanged; ADR-0004 chrome unchanged.

## Scenarios

### S1 — Flat card stack: Self-introduction label and shared chrome

Status: superseded by ADR-0009 S1

The user opens the Portrait page and sees Self-introduction, Reflection, and a voice card per configured language. Each card has Update, Generate, Save, and Copy. Copy uses the current textarea; Save enables only when dirty. Reflection Copy is present for chrome parity.

### S2 — Self-introduction Update vs Generate

Status: superseded by ADR-0007 S1–S2

The user runs Self-introduction Update (prior text + always CV + all Have + day-filtered letter accents; preserve/minimal-edit) or Generate (full Self-introduction corpus, no preserve-prior), reviews a line-level diff, and Saves. Want, feedback, and raw letters are not in this corpus. Voice and Reflection chrome are not invoked.

### S3 — Self-introduction credibility and letter-accent prep

When CV/Have and letter accents disagree, the draft prefers CV/Have. Letter prep runs in fixed order: per letter, detect language and translate into English when it is a configured translation source language (else treat as English); then merge each English letter one-by-one into a running meta-cover letter (remove common phrase accumulation; keep unique constructions); then clean/scrub the meta-cover letter for Self-introduction prompt use (contacts/employer/role with no mid-word holes; no delimiter dump). Strip contacts from prep and final; strip employer/contact from Copy; fold role/employer clues into wide themes; keep person-truths; drop job-bound biography from Copy. Spejder may keep the synthesized meta-cover letter as a hidden text artifact for later Update (not UI, not Copy). The accepted draft is English first-person free prose — not a delimiter-joined stack of near-identical accent fragments. If non-empty cover-letter text was present on applicable jobs before prep and translate+merge+scrub leave nothing usable for the accent feed, refuse the whole Update/Generate even if CV and Have are usable (no accept-ready draft; no CV/Have-only Self-introduction returned or saved). No non-empty cover-letter text before prep stays ADR-0007 Empty slice-skip.

### S4 — Self-introduction result contract

Generate or Update for Self-introduction uses a prompt that states purpose, width, exclusions, credibility, first person, free prose, and soft usable-as-chat-context — with no hard word count — and the accepted draft matches that shape.

### S5 — Reflection Update vs Generate; report-driven visible text

Status: superseded by ADR-0008 S1

The user runs Reflection Generate (full recount into a new report, then visible Reflection) or Update (prior report + delta since last successful accept, then visible Reflection). Visible text is structured with variable interest-area parts shaped by report counts, not a raw tally dump. Other blocks are unaffected. Copy remains for parity.

### S6 — Reflection report artifact

After a successful Reflection Generate or Update accept, a technical analysis report with counts exists as a persisted text artifact beside other generated artifacts, is not shown in the UI, is used only as write input for later Reflection work, and is never what Copy places on the clipboard.

### S7 — Boundaries with Voice; L1/L2 chrome independence

Self-introduction letter-accent prep does not change Voice tone mining. Reflection applied-position analysis does not change Voice. Voice cards and Voice Update/Generate behavior remain as the still-accepted ADR-0003 Voice scenarios state. Distinct voice languages stay independent: L1 accept or decline never invokes L2 chrome.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | English and one non-empty optional L are configured; Self-introduction, Reflection, and voice files may be empty or filled | User opens the Portrait page | Flat card stack shows a card titled Self-introduction, Reflection, English voice, and L voice; each voice heading/label identifies its language; Self-introduction and Reflection are not labeled as voice-language blocks; each card shows Update, Generate, Save, and Copy |
| Empty | Three optional slots exist; only two are non-empty | User opens the Portrait page | Voice cards = English + those two non-empty optionals only (no empty-slot skeleton) |
| Conflict | Three optional slots exist; all three are non-empty | User opens the Portrait page | Voice cards = English + those three optionals (no artificial hard cap of two) |
| Conflict | Self-introduction textarea equals saved file; Reflection textarea differs from its file | User views Save on each card | Self-introduction Save is disabled; Reflection Save is enabled (dirty); Copy on either card copies that card’s current textarea contents |
| Conflict | Self-introduction textarea equals saved file; voice L textarea differs from its file | User views Save on each card | Self-introduction Save is disabled; voice L Save is enabled (dirty); Copy on either card copies that card’s current textarea contents |
| Failure that matters | Self-introduction textarea is empty | User views Self-introduction Save | Self-introduction Save is disabled |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Self-introduction has committed text and last-generated date D; CV, Have, Want, feedback, raw letters, and letter accents exist; some accents fall before D and some on or after D | User uses Self-introduction Update, reviews the line-level prior-vs-draft diff, and accepts via Self-introduction Save | Update input includes prior committed Self-introduction, full CV, all Have, and only letter accents with last-mod calendar day ≥ D, with preserve/minimal-edit instructions; Want, feedback, and raw letter bodies are not included as corpus sources; line-level diff shown before persist; after accept, committed Self-introduction equals accepted text and last-generated date is after D; Reflection and voice committed texts unchanged |
| Conflict | Self-introduction has committed text; full Self-introduction corpus available; last-generated date D may exist | User uses Self-introduction Generate, reviews the line-level prior-vs-draft diff, and accepts via Save | Generation input includes full CV, all Have, and all applicable letter accents (including before-D when D exists); Want, feedback, and raw letter bodies are not included as corpus sources; Update-style preserve/minimal-edit instructions for prior Self-introduction are not applied; line-level diff vs previously committed shown before persist; after accept, committed equals accepted and last-generated date is set/updated; Reflection and voice unchanged |
| Empty | Self-introduction has no last-generated date | User views Self-introduction chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |
| Empty | Self-introduction has last-generated date D; user edits the textarea then Saves without Update/Generate | User Saves Self-introduction | File updates to textarea contents; last-generated date remains D |
| Failure that matters | Committed Self-introduction exists | User uses Self-introduction Update or Generate and declines without accept | Committed Self-introduction unchanged; last-generated date unchanged |
| Failure that matters | Self-introduction Update or Generate is in progress | User starts another Update or Generate on Self-introduction | Concurrent request for Self-introduction is refused (observable busy/conflict for that block); other blocks’ chrome remain usable |
| Second try | Committed Self-introduction exists; last-generated date D | User runs Self-introduction Update or Generate and the model fails | Committed Self-introduction is unchanged; error shown on that block; last-generated date remains D |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | CV/Have state person-truth P; a letter accent states conflicting claim Q; letters also contain employer E, role string R, and contact C | User uses Self-introduction Generate or Update, accepts, then Copies | After accept, draft and Copy contain person-truth P and do not contain Q, E, or C; Copy does not contain role string R from the letter fixture |
| Success | Multiple cover letters share repeated stock phrases and also unique constructions; some letters are in a configured translation source language mixed with English; letters contain contacts, employer, role strings, and words that must survive scrub without mid-word letter-drop | User uses Self-introduction Generate or Update and accepts | Prep translates each configured-source-language letter into English first (English letters stay English), then merges those English letters one-by-one into a meta-cover letter (common phrase accumulation removed; unique constructions kept), then scrubs contacts/employer/role without mid-word holes in unrelated words and without a delimiter dump; accepted draft is English first-person free prose; draft is not a delimiter-joined stack of near-identical accent fragments and does not endlessly repeat one opening line |
| Failure that matters | Non-empty cover-letter text is present on applicable jobs before letter-accent prep starts; usable CV and Have exist; after translate, merge, and scrub, nothing usable remains for the accent feed; committed Self-introduction and last-generated date may be absent or present | User runs Self-introduction Generate or Update | Hard fail / refuse even though CV and Have are usable: no accept-ready draft; committed Self-introduction unchanged (still absent if it was absent); error shown on that block; last-generated date unchanged (still absent if it was absent); no CV/Have-only Self-introduction is returned or saved |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Self-introduction corpus is available; fixture includes a target role/employer | User uses Self-introduction Generate or Update and accepts | Prompt text includes the listed contract cues (purpose, width / no role-conditioned sections, exclusions, credibility, first person, free prose, soft usable-as-chat-context) and has no hard word-count limit; accepted text is English, first-person, and has no section heading that names the fixture target role/employer |
| Failure that matters | Self-introduction corpus is available | User runs Self-introduction Generate or Update and accepts | No separate job-targeted cover-letter artifact is written; only the Self-introduction committed text (and its last-generated date) change among letter-like outputs |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Reflection has committed visible text, a prior report, and last-generated date D; Want, feedback, and applied-position material exist with some changes since D; the rebuilt report names more than one interest area | User uses Reflection Update, reviews the line-level prior-vs-draft diff for visible Reflection, and accepts via Reflection Save | Update rebuilds from the prior report plus delta since last successful accept (status re-entry allowed as low noise); after accept, visible Reflection has more than one interest-area section whose headings match areas present in the report; the visible card text is not only a line-per-count listing of the report’s numeric tallies; last-generated date is after D; Self-introduction and voice unchanged |
| Conflict | Reflection corpus available; last-generated date D may exist; the new report names more than one interest area | User uses Reflection Generate, reviews the line-level prior-vs-draft diff, and accepts via Save | Generation performs a full recount into a new report from Want, feedback, and applied-position analysis (full applicable corpus, not limited to since-D); Update-style preserve/minimal-edit of prior visible Reflection alone is not the generation mode; after accept, visible Reflection has more than one interest-area section whose headings match areas present in the report; the visible card text is not only a line-per-count listing of the report’s numeric tallies; last-generated date is set/updated; Self-introduction and voice unchanged |
| Empty | Reflection has no last-generated date | User views Reflection chrome | Update is disabled with hint “Generate once first.”; Generate remains available to invoke |
| Empty | Reflection has last-generated date D; user edits the visible textarea then Saves without Update/Generate | User Saves Reflection | File updates to textarea contents; last-generated date remains D; prior report unchanged |
| Failure that matters | Committed Reflection exists | User uses Reflection Update or Generate and declines without accept | Committed visible Reflection unchanged; last-generated date unchanged; prior report unchanged |
| Failure that matters | Reflection Update or Generate is in progress | User starts another Update or Generate on Reflection | Concurrent request for Reflection is refused (observable busy/conflict for that block); other blocks’ chrome remain usable |
| Second try | Committed Reflection and prior report exist; last-generated date D | User runs Reflection Update or Generate and the model fails | Committed visible Reflection unchanged; prior report unchanged; error shown on that block; last-generated date remains D |

### S6

| Case | Given | When | Then |
|------|-------|------|------|
| Success | User completes Reflection Generate or Update and accepts | System persists outcomes for that accept | A technical analysis report with counts is stored as a text artifact beside other generated artifacts (not in the database); the report is not shown on the Portrait page UI; later Reflection Update/Generate may read it as write input |
| Failure that matters | Reflection has a persisted report and visible committed text | User uses Reflection Copy | Clipboard receives the current visible Reflection textarea contents, not the report artifact |

### S7

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Voice L has committed text and applicable letters; Self-introduction and Reflection corpora also exist | User uses Self-introduction Update/Generate or Reflection Update/Generate and accepts | Voice L committed text, last-generated date, and Voice mining exclusions are unchanged; Voice chrome was not required to run |
| Conflict | Distinct committed voice texts exist for L1 and L2 | User uses L1’s Update or Generate and accepts via L1’s Save | Only L1 committed voice updates; L2 unchanged; L2’s Update/Generate/Save/Copy not invoked |
| Failure that matters | Distinct committed voice for L1 and L2 | User uses L1’s Update or Generate and declines | L1 and L2 committed voice unchanged; L2’s Update/Generate/Save/Copy not invoked |
| Failure that matters | Voice L Update or Generate rules from still-accepted ADR-0003 Voice scenarios apply | User looks for this ADR to redefine Voice letter-tone mining or Voice insufficient placeholder behavior | Voice letter-tone mining, detection, insufficient placeholder, and Voice day-window behavior remain as those still-accepted Voice scenarios state; this ADR does not replace them |
