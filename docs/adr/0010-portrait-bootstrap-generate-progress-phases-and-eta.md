# ADR-0010: Portrait bootstrap Generate/Update — live progress phases and soft ETA

Status: accepted

## Problem

While Self-introduction, Reflection, or Voice **Generate** or **Update** is running, the user only sees an opaque busy state. They cannot tell which under-the-hood prepare phase the process is on, and they get no ETA. Portrait chrome already has a shared status after Copy (button order and placement locked elsewhere), but that status does not yet carry honest in-progress phase and time cues.

## Intent

While Generate or Update runs on those bootstrap cards, show the **current prepare phase** in product language and a **soft ETA** when one is measurable. When time is not measurable, show the phase only — no ETA clause and no explicit unknown-time cue. Do not invent fake precision. Use the existing shared end-of-row status so the four buttons stay put. While prepare is in flight on a card, disable both Generate and Update on that card (shared busy lock); the server still refuses a concurrent call that reaches it; no blocking alert is required.

## Decision

1. **Progress lives in the shared end-of-row status.** While a Self-introduction, Reflection, or Voice card’s Generate or Update is in progress, the current phase (and ETA cue when shown) appears only in that card’s shared status area after Copy. Generate, Update, Save, and Copy stay consecutive left to right with no status text between them. Idle cards do not show an in-progress phase label. When the run ends in error, the in-progress phase is replaced by that card’s error in the same shared status area — not left stuck on a stale phase.

2. **Phase labels are product language for real prepare steps.** The status names the phase the process is actually on. Labels mirror real work without leaking internal paths or implementation detail. For Self-introduction, phases include at least: translating letters; merging meta-cover; scrubbing; fitting context; calling model; reviewing draft — advancing as those steps run (skipping a phase that does not apply on a given run is fine). Reflection and Voice use the same rule with product-language labels for *their* real prepare steps. Opaque “busy” alone is not enough once a named phase is known.

3. **ETA when measurable; phase-only when not — never fake precision.** When enough timing signal exists to form a soft estimate, the shared status **must** show that soft ETA in whole minutes or coarser (not second-precision). When ETA is not measurable, the shared status shows the phase only: no ETA clause, no numeric countdown, and no explicit “unknown” / no-time cue label. ETA may change as phases advance; it must not claim certainty the process does not have.

4. **Transport: polled progress status (not streaming push, not client-only phase scripts).** Starting Generate or Update begins the block’s work under the existing busy lock. While that block is busy, the UI learns the current phase and ETA by **repeatedly asking** for that block’s progress status (the same polling family already used elsewhere in Spejder for long background work with stage messages). Successive polls may show different phases as the server advances. The client must not invent or advance a phase sequence without server-confirmed progress. Server→client streaming push for this progress is ruled out. A multi-step API that only returns canned client-side phase labels without server-owned current phase is ruled out.

5. **Busy lock — disable both Generate and Update while prepare is in flight.** While prepare is in flight on a card, both Generate and Update on that card are disabled (unavailable) — observable same-tab busy. The server still refuses a concurrent Generate or Update that reaches it with an observable busy/conflict (including multi-tab). No blocking alert is required. Progress display must not weaken or bypass that lock. Other blocks’ chrome remain usable. While that busy stands, a progress-status read for the busy block still reports the first run’s current in-progress phase (not idle / not fabricated idle).

6. **Unchanged elsewhere.** Button order, Update-gate hint medium, corpus/prep/hard-fail/slice-skip rules, accept/date/diff, Save dirty rules, and Copy behavior stay as their still-accepted scenarios state. This record only adds live phase + soft ETA when measurable (phase-only when not) into the shared status during Generate/Update, locks how that progress is observed, and locks same-tab busy as both Generate and Update disabled (no blocking alert).

## Consequences

**Alternative that lost:** Keep opaque busy-only status with no phase or ETA. Or push progress over a streaming channel. Or drive the UI from a client-only list of phase labels tied to a multi-step API without a server-owned current phase. Or put progress between the four buttons or in a second status region that moves chrome. Or show a second-precision countdown, or an explicit “unknown” / no-time cue, when time is not measurable. Or omit a soft ETA from shared status when one is measurable. Or leave Generate clickable while Update/Generate prepare is in flight and rely on a blocking alert (or server refuse alone) for same-tab busy.

**Why this wins:** Polled progress matches Spejder’s existing long-running stage-status pattern, keeps one status chrome after Copy, and makes phase + ETA testable without reopening corpus, failure semantics, or button layout. Soft ETA is required when measurable and omitted entirely when not — honest without fake precision or an “unknown” label. Server-owned phases prevent a spinner that lies about which step is running. Same-tab busy disables both Generate and Update so the user cannot start a second prepare from that card; the server still refuses multi-tab races; progress for the first run remains readable; no blocking alert is required.

**What this locks / rules out:**

- In-progress Generate/Update on Self-introduction, Reflection, and Voice: shared status after Copy shows current product-language phase; soft ETA in whole minutes or coarser when measurable (must show); phase only when not measurable — no numeric countdown, no explicit unknown-time cue; no second-precision fake timers.
- Self-introduction phase vocabulary includes translating letters, merging meta-cover, scrubbing, fitting context, calling model, reviewing draft (as those steps apply).
- Progress observed by polling a busy block’s progress status; phase advances only when a progress-status response reports the new phase; not streaming push; not client-invented phase advance without server confirmation.
- Four buttons remain Generate → Update → Save → Copy consecutive; progress does not sit between them.
- While prepare is in flight on a card: both Generate and Update on that card are disabled (observable same-tab busy); no blocking alert required; a concurrent request that reaches the server is refused with observable busy/conflict (including multi-tab); while that busy stands, progress-status for that block still reports the first run’s current phase (not idle); other blocks remain usable.
- Does not change Update-gate, corpora, hard-fail / slice-skip, accept/date/diff, Save, or Copy rules.

## Scenarios

### S1 — Live phase and soft ETA in shared status during Generate/Update

The user starts Generate or Update on a Self-introduction, Reflection, or Voice card. While that block is busy, the shared status after Copy shows the current prepare phase in product language and a soft ETA in whole minutes or coarser when measurable; when not measurable, phase only (no ETA clause, no explicit unknown-time cue). The four buttons stay consecutive. While prepare is in flight, both Generate and Update on that card are disabled (no blocking alert required); a concurrent request that reaches the server is refused with observable busy/conflict; progress-status still reports the first run’s current phase. When the run fails, error replaces the in-progress phase in that same status area.

### S2 — Self-introduction phases mirror prepare product language

During Self-introduction Generate or Update, when the process is on a given prepare step, the shared status names that step in product language (translating letters; merging meta-cover; scrubbing; fitting context; calling model; reviewing draft) rather than only an opaque busy word.

### S3 — Progress observed by polling

While a bootstrap card’s Generate or Update is running, the UI obtains the current phase and ETA by polling that block’s progress status. The shown phase changes only when a progress-status response reports the new phase. Same-tab busy disables both Generate and Update while prepare is in flight (no blocking alert required); a concurrent request that reaches the server is refused with observable busy/conflict; progress-status still reports the first run’s phase. Idle or not-busy progress reads do not fabricate an in-progress phase. Streaming push is not used for this progress.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Self-introduction, Reflection, or Voice Generate or Update is in progress; the process is on a known prepare phase P; a soft ETA is measurable | User views that card’s button row | Shared status after Copy shows phase P and a soft ETA in whole minutes or coarser; Generate, Update, Save, and Copy remain consecutive left to right with no status text between them |
| Empty | That same card type’s Generate or Update is in progress; phase P is known; ETA is not measurable | User views that card’s shared status | Shared status shows phase P; no numeric countdown or second-precision timer; no explicit unknown-time cue; the four buttons remain consecutive with status only after Copy |
| Empty | That card is idle (no Generate or Update in progress) | User views that card’s shared status | No in-progress prepare-phase label is shown for that card |
| Failure that matters | Generate or Update was showing an in-progress phase on that card and the run fails | User views that card’s button row | In-progress phase is replaced by error text in the same shared status area after Copy; Generate, Update, Save, and Copy remain consecutive with no status text between them |
| Failure that matters | Generate or Update is in progress on that card (progress may be showing) | User views that card’s button row, or a concurrent Generate/Update for that block still reaches the server | While prepare is in flight, both Generate and Update on that card are disabled (unavailable) — observable same-tab busy; no blocking alert is required; a concurrent request that reaches the server is refused with observable busy/conflict (including multi-tab); while that busy stands, a progress-status read for the same block still reports the first run’s current in-progress phase (not idle / not fabricated idle); other blocks’ chrome remain usable |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Self-introduction Generate or Update is in progress and the process is on one of: translating letters; merging meta-cover; scrubbing; fitting context; calling model; reviewing draft | User views Self-introduction shared status | Status names that prepare phase in product language (not opaque busy alone); status sits after Copy; the four buttons remain consecutive |
| Failure that matters | Self-introduction Generate or Update is in progress on a named prepare phase and the run fails | User views Self-introduction shared status | Named in-progress phase is replaced by error in the shared status after Copy; buttons remain consecutive |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Generate or Update is in progress on that block; server-owned progress advances from phase P1 to a later phase P2 | User polls that block’s progress status once before the advance and once after | The earlier response’s phase is P1; the later response’s phase is P2; the shown phase changes only when a progress-status response reports the new phase |
| Empty | That block is not busy (idle / no Generate or Update in progress) | User obtains progress for that block by polling | Response indicates not in progress / idle; no fabricated in-progress prepare phase is reported |
| Failure that matters | Generate or Update is in progress on that block | User views that block’s chrome, or starts another Generate or Update that reaches the server | Same-tab: both Generate and Update are disabled while prepare is in flight (no blocking alert required); a concurrent request that reaches the server is refused with observable busy/conflict; a progress-status poll for that busy block still reports the first run’s current phase (not idle) |
