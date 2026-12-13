# ADR-0013: Operator landing page vs maintainer notes

Status: accepted

## Problem

The user-facing package README is the document people are shown: the GitHub product page. It currently mixes that story with long command-flag lists, folder-layout encyclopedias, a Notes section, and dashboard internals (score-badge arithmetic, list-size rules, merge and promote/avoid behavior). A first-time human has to hunt for what the product is and how to run it. Maintainer detail that is still useful is not the problem; putting it on the first screen is.

## Intent

The landing page reads as a human product page. An operator can see what it is, writing about it, how to run a short quick start, and one screen of the dashboard, then follow a route to more command and dashboard detail. Technical inventories stay in existing maintainer notes. There is no second competing user README and no contributing guide unless it is unavoidable.

## Decision

1. **One operator-shown document.** The package README is the GitHub product page: operator story, not a maintainer dump. Existing companion notes keep encyclopedias. Do not add a second user README. Do not add a contributing guide for this split.

2. **Centered first-row illustration, then name, then pitch.** The landing page opens with a centered first row that is only the brand illustration, then the product name as the title, then the one-line pitch. The illustration is not inline on the title line. The mark is a high-resolution true-transparent image in the same punched-through family as the browser tab icon (not an opaque filled dump, not a pixelated downsample). It is not a first-viewport dominant hero. The illustration does not replace the name or the opening pitch. This record does not reopen tab icons or the report heading mark.

3. **What it is, as outcomes.** The landing page states what the operator gets (parse job mail, score from a profile, triage in a browser). It does not use a Features encyclopedia of internals. A Features heading is not required if those outcomes live in the opening or a short “what it is.” Drop a table of contents once the page is short. There is no Notes section on the landing page; that material moves to maintainer notes.

4. **Writing stays.** The writing list (posts about the product) stays on the landing page. It is part of the human product surface.

5. **How to run is a quick start.** Require a current Python, a virtual environment, and one install line. The default is: clone the product and install from that folder. One sentence covers the nested case (the package lives inside a larger project folder; run from that project folder). Quick start: create a profile, drop job-mail files in the inbox, process the inbox and/or serve the GUI, open the local browser address. Optional on-device language-model setup is a pointer to the language-model notes, not a landing-page recipe. Two or three commands on the landing page plus serve-the-GUI is enough. Remaining commands and flags live in the CLI notes. The landing page has a clear route there. The landing page is not a second command encyclopedia.

6. **Dashboard is one screen.** The landing page names the tabs and toolbars and gives one sentence each for triage, apply, skills, and companies, and it includes a route to the dashboard notes. It does not explain score-badge arithmetic, list-size internals, the merge dialog, or promote/avoid rules.

7. **Your files, short.** The landing page lists the operator’s files in one short list: profile, job database, inbox, outbox. No schema table. Maintainers follow config and database notes.

8. **Agent guide matches the split.** The agent guide’s landing-page policy is: operator story (quick start, one-screen dashboard, pointers) on the landing page; flag encyclopedias and dashboard internals in companion notes. That replaces the older rule that user-facing command and dashboard detail belonged on the README. Migration trivia and internal flags still must not appear in landing-page feature bullets.

## Consequences

**Alternative that lost:** Keep one README that is both product page and maintainer encyclopedia (current). Or add a second user README or a contributing guide so the GitHub page can stay a dump.

**Why this wins:** The document people are shown becomes a product page they can finish. Flags, layouts, and dashboard rules remain findable in notes that already exist, so maintainers are not asked to invent a parallel user manual. One landing page plus companions beats two user READMEs.

**What this locks / rules out:**

- The package README is the only operator-shown product page. A second user README and a contributing guide for this split are out.
- Brand identity on that page is a centered first-row high-resolution true-transparent illustration (same punched-through family as the browser tab icon, not an opaque filled dump, not a pixelated downsample), then the product name as the title, then the one-line pitch — not inline on the title line, not a first-viewport dominant hero. The illustration does not replace name or opening; missing illustration must not blank that prose. This record does not change tab icons or the report heading mark.
- A Features encyclopedia heading is not required. Outcomes may live in the opening or “what it is.” Name, opening pitch, and (when present) the first-row illustration remain required. After this record is accepted, tests that still require a Features heading or an inline composed header may be rewritten to match this Then; they must not drop name, opening, or illustration.
- No table of contents once the page is short. No Notes section on the landing page.
- Landing-page commands: install, serve the GUI, two or three others, plus a route to the CLI notes. Remaining commands and flags are not on the landing page.
- Landing-page dashboard: tab names, toolbar names, one-sentence jobs (triage / apply / skills / companies), and a route to the dashboard notes. Score-badge arithmetic, list-size internals, merge-dialog rules, and promote/avoid rules are not on the landing page.
- How to run: current Python, virtual environment, one install line for clone-as-folder; one sentence for nested project folder. Not a two-layout encyclopedia.
- Your files: short list only; no schema table on the landing page.
- Agent guide: operator story on the landing page; encyclopedias in companions. Internal flags and migration trivia stay out of landing-page feature bullets.
- Stuffing flags, list-size internals, merge rules, or promote/avoid rules back onto the landing page is invalid even if the product story is also present.

## Scenarios

### S1 — First-time human opens the product page

A first-time human opens the GitHub product page (the user-facing package README) to learn what Spejder is and how to start.

### S2 — Operator wants remaining commands and flags

An operator who already has the quick start needs the rest of the commands and flags and follows the route from the landing page.

### S3 — Dashboard one screen; internals stay off the landing page

The operator reads the dashboard part of the landing page. Maintainer dashboard and command detail must not return to that page.

### S4 — What the product does without a Features encyclopedia heading

A visitor looks for what the product does. Outcomes may be in the opening or “what it is.” A Features heading is optional. The first-row centered illustration, then product name, then pitch still hold.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The landing page is the operator product page | A first-time human opens it | They see a centered first-row high-resolution true-transparent brand illustration (same punched-through family as the browser tab icon, not an opaque filled dump, not a pixelated downsample), then the product name as the title, then the one-line opening pitch; the illustration is not on the same line as the title; the illustration does not replace the name or the opening; it is not a first-viewport dominant hero; they see what the product does as outcomes, the writing list, how to run (current Python, virtual environment, one install line, quick start: create a profile, drop job mail in the inbox, process inbox and/or serve the GUI, local browser address), one dashboard screen (tab names, toolbar names, one sentence each for triage, apply, skills, companies, and a route to the dashboard notes), and a route to remaining CLI detail; they also see one short list of the operator’s files — profile, job database, inbox, outbox — and they do not see a schema table; they do not see a remaining-command flag catalog, a two-layout encyclopedia, a Notes internals section, or score-badge arithmetic |
| Failure that matters | The landing page is written as a maintainer dump (flag catalog, two-layout encyclopedia, Notes internals, score-badge arithmetic) without that product story | A first-time human opens it | The landing page fails as the operator product page. Specifically: the document contains at least one of (remaining-command flag catalog, two-layout encyclopedia, Notes internals, score-badge arithmetic) and does not contain the full product-story set (centered first-row illustration, then product name as the title, then opening pitch; outcome prose; writing list; quick start: current Python, virtual environment, one install line, create a profile, drop job mail in the inbox, process inbox and/or serve the GUI, local browser address; one dashboard screen as in S3; routes to remaining CLI and dashboard detail) |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The landing page has a quick start only | The operator wants remaining commands and flags | The landing page contains a clear route to the CLI notes and does not list remaining command flags; the CLI notes contain those remaining commands and flags; there is no second user README |
| Empty route | The landing page has no route to the CLI notes | The operator looks for remaining commands from the landing page | Remaining command flags are still not on the landing page (inlining flags is not the repair); remaining commands stay in the CLI notes |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The operator is on the landing page | They read what the dashboard is for | The landing page names the tabs and toolbars and gives one sentence each for triage, apply, skills, and companies, and it includes a route to the dashboard notes; it does not explain score-badge arithmetic, list-size internals, the merge dialog, or promote/avoid rules |
| Failure that matters | Someone would put remaining-command flag lists, list-size internals, merge-dialog rules, or promote/avoid rules on the landing page (even when the product story is also present) | That text is on the landing page | The landing page is invalid: those belong only in maintainer notes (CLI notes or dashboard notes), not on the landing page |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Outcomes live in the opening or a short what-it-is and there is no Features encyclopedia heading | The visitor looks for what the product does | They still find the centered first-row illustration, then the product name as the title, then the opening pitch, and outcome prose in the opening or what-it-is; a Features heading is not required |
| Empty | There is no Features heading and no outcome prose in the opening or what-it-is | The visitor looks for what the product does | The landing page is invalid: name and opening identity are not enough without a statement of what the product does |
