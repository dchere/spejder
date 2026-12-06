# ADR-0009: Portrait bootstrap chrome — Generate then Update, tooltip Update gate, shared end-of-row status

Status: accepted

Supersedes: ADR-0006 S1

## Problem

Self-introduction, Reflection, and Voice cards already share Update, Generate, Save, and Copy, and already disable Update until the first successful Generate+accept with the hint “Generate once first.” Accepted scenarios do not lock left-to-right button order, whether that hint may appear as ordinary row text that shifts layout, or where busy and error status sit relative to the four buttons. Cards can therefore show Update before Generate, push the row with a visible gate hint, or place status between controls so the buttons jump.

## Intent

Identical chrome across those bootstrap cards: fixed button positions, a layout-stable Update-gate hint, and one shared status at the end of the row so the four buttons never move apart.

## Decision

1. **Button order.** On Self-introduction, Reflection, and Voice cards, the four controls appear left to right as **Generate**, then **Update**, then **Save**, then **Copy** — not Update before Generate. Those four stay consecutive: no status text between them.
2. **Update-gate hint medium.** When Update is disabled for lack of a last-generated date, the string “Generate once first.” is a hint on the disabled Update control only (for example title, tooltip, or accessible description). It is not ordinary visible row text that pushes or reflows the button row. When Update is enabled because a last-generated date exists, that string is absent from Update’s title, tooltip, and accessible description, and is not ordinary visible button-row text. Generate stays available while the gate is closed, except while prepare is in flight on that card — then both Generate and Update are disabled (same busy lock as ADR-0010; no blocking alert required). Existing Update-gate Empty Thens that only require the hint string and a disabled Update remain true; this record adds the medium, absence-when-enabled, layout rules, and that prepare-in-flight exception.
3. **Shared end-of-row status.** Busy, error, and similar status for that card appear only in one shared status area after Copy at the very end of the button row. When status is showing, Generate, Update, Save, and Copy remain consecutive in that left-to-right order with no status text between them. Status must not sit between buttons or separate them.
4. **Unchanged elsewhere.** Card labels, voice-card presence rules, Save dirty/empty enablement, Copy from the current textarea, Update vs Generate corpus/modes, accept/date/diff, hard-fail and slice-skip rules, and ADR-0004 panel chrome stay as their still-accepted scenarios state. Errors remain on that card; this record only places that card’s chrome status after Copy when status is showing.

## Consequences

**Alternative that lost:** Leave button order unspecified (or Update then Generate as listed in ADR-0006 S1), allow “Generate once first.” as visible row text beside the controls, and keep per-message or between-button status so the row reflows. Or supersede every Empty Update-gate row just to restate the same hint string with a new medium.

**Why this wins:** One small chrome decision makes order, hint medium, and status placement testable without reopening corpus, gate timing, or failure semantics. Leaving Empty Update-gate Thens standing keeps the gate string and disabled Update; additive rows only pin tooltip-style placement and end-of-row status. Superseding ADR-0006 S1 replaces the Success listing that put Update before Generate while carrying forward the rest of that stack’s still-needed Thens.

**What this locks / rules out:**

- Left-to-right order on Self-introduction, Reflection, and Voice: Generate, Update, Save, Copy, consecutive with no status text between them.
- “Generate once first.” only as a hint on disabled Update — not visible ordinary row text that shifts the button row; absent from Update (title, tooltip, accessible description) and from ordinary button-row text once a last-generated date exists.
- Generate remains available while the Update gate is closed, except while prepare is in flight on that card (both Generate and Update disabled; no blocking alert) — same busy lock as ADR-0010.
- When busy or error status is showing: only in the shared area after Copy; the four buttons remain consecutive in that order with no status text between them.
- Does not change when Update becomes enabled (aside from prepare-in-flight busy), Save dirty rules, Copy contents, Update/Generate modes, or hard-fail / slice-skip outcomes.
- Does not reopen ADR-0004 page title or hidden-until-Portrait-mode chrome.

## Scenarios

### S1 — Flat card stack: Generate · Update · Save · Copy; shared status after Copy

Supersedes: ADR-0006 S1

The user opens the Portrait page and sees Self-introduction, Reflection, and a voice card per configured language. Each card shows Generate, Update, Save, and Copy consecutive left to right with no status text between them. When busy or error status is showing, that text sits only after Copy in a shared status area. Copy uses the current textarea; Save enables only when dirty. Reflection Copy remains for chrome parity. Voice-card presence and Save dirty/empty rules match what ADR-0006 S1 required aside from button order and status placement.

### S2 — Update-gate hint on disabled Update only

When a bootstrap card has no last-generated date, Update is disabled and “Generate once first.” is available only as a hint on that Update control — not as ordinary visible row text that shifts the button row. Generate remains available except while prepare is in flight on that card (both Generate and Update disabled; no blocking alert). This clarifies medium and layout; it does not replace the Empty Update-gate rows that still require the hint string and disabled Update.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | English and one non-empty optional L are configured; Self-introduction, Reflection, and voice files may be empty or filled | User opens the Portrait page | Flat card stack shows a card titled Self-introduction, Reflection, English voice, and L voice; each voice heading/label identifies its language; Self-introduction and Reflection are not labeled as voice-language blocks; each card’s button row shows Generate, then Update, then Save, then Copy left to right, with no status text between those four buttons |
| Empty | Three optional slots exist; only two are non-empty | User opens the Portrait page | Voice cards = English + those two non-empty optionals only (no empty-slot skeleton) |
| Conflict | Three optional slots exist; all three are non-empty | User opens the Portrait page | Voice cards = English + those three optionals (no artificial hard cap of two) |
| Conflict | Self-introduction textarea equals saved file; Reflection textarea differs from its file | User views Save on each card | Self-introduction Save is disabled; Reflection Save is enabled (dirty); Copy on either card copies that card’s current textarea contents |
| Conflict | Self-introduction textarea equals saved file; voice L textarea differs from its file | User views Save on each card | Self-introduction Save is disabled; voice L Save is enabled (dirty); Copy on either card copies that card’s current textarea contents |
| Failure that matters | Self-introduction textarea is empty | User views Self-introduction Save | Self-introduction Save is disabled |
| Failure that matters | A Self-introduction, Reflection, or voice card shows busy or error status for that block | User views that card’s button row | The busy or error text appears only in the shared status area after Copy; Generate, Update, Save, and Copy remain consecutive in that left-to-right order with no status text between them |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Empty | A Self-introduction, Reflection, or voice card has no last-generated date | User views that card’s chrome | Update is disabled; “Generate once first.” is available only as a hint on the disabled Update control (title, tooltip, or accessible description); that string is not shown as ordinary visible text in the button row that shifts Generate, Update, Save, or Copy; Generate remains available to invoke |
| Success | That same card type has a last-generated date | User views that card’s chrome | Update is enabled for the Update-gate reason; “Generate once first.” is absent from Update (title, tooltip, and accessible description) and is not ordinary visible text in the button row |
| Failure that matters | A Self-introduction, Reflection, or voice card has no last-generated date; busy or error status is also showing for that block | User views that card’s button row | Update stays disabled with “Generate once first.” only as a hint on Update; that string is not ordinary visible row text; status text appears only in the shared area after Copy; Generate remains available to invoke except while prepare is in flight on that card, when both Generate and Update are disabled (same busy lock as ADR-0010); no blocking alert is required |
