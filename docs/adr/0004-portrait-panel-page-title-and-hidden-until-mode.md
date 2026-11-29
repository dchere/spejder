# ADR-0004: Portrait panel keeps report title and stays hidden until Portrait mode

Status: accepted

Extends chrome for the same Portrait panel as ADR-0003 (same-page card stack). Does not replace ADR-0003 S1’s card-stack Then.

## Problem

When bootstrap portrait/voice cards are on the dashboard page, the page title / heading can become a block label (for example Voice) instead of the report title, and the portrait card stack can show on non-Portrait tabs because panel visibility fails to keep that chrome off-screen.

## Intent

Portrait panel chrome keeps the report page title and keeps the portrait stack off-screen until Portrait mode.

## Decision

Keep bootstrap cards on the same page as today’s Portrait panel (align with ADR-0003 Decision #1). Ensure:

1. The dashboard page title / heading is always the report title when those cards are rendered — never a portrait, voice, or reflection block label.
2. The portrait panel starts not visible and stays not visible until Portrait mode; bootstrap cards stay on the same page but are not shown on other tabs until Portrait mode.

## Consequences

**Alternative that lost:** Split bootstrap cards onto a separate page so title and visibility cannot collide with other dashboard tabs; or leave page title and panel visibility unspecified and treat ADR-0003’s “same page as Portrait panel” as enough.

**Why this wins:** Same-page cards stay as ADR-0003 decided, while two explicit chrome Thens close the gap that “same page” implied but did not write — report title stays the page title, and the stack stays off other tabs until Portrait mode.

**What this locks / rules out:**

- Bootstrap cards remain on the same page as the Portrait panel; a separate page for those cards is out of scope.
- When those cards are rendered, the page title / heading must be the dashboard/report title; it must not become a portrait, voice, or reflection block label.
- The portrait panel must start not visible and stay not visible until Portrait mode; bootstrap cards stay on the same page but are not shown on other tabs until Portrait mode.
- Does not reopen or replace ADR-0003’s flat card-stack contents, labels, or per-card chrome.

## Scenarios

### S1 — Page title stays the report title

The user opens the dashboard with bootstrap portrait/voice cards on the page and checks the page title / heading.

### S2 — Portrait panel hidden until Portrait mode

The user views a non-Portrait tab (or the page before Portrait mode) while bootstrap cards exist for the Portrait panel.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Bootstrap portrait/voice cards are rendered on the dashboard page | User views the page title / heading | The visible main dashboard page heading equals that report’s usual report heading (the heading the dashboard shows for the report), and is not equal to a Portrait, Reflection, or Voice block label |
| Failure that matters | Bootstrap cards are rendered and a voice (or other block) label is present on a card | User views the page title / heading | The visible main dashboard page heading is not equal to that card’s block label |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Bootstrap cards exist for the Portrait panel; the user is not in Portrait mode | User views a non-Portrait tab | The Portrait panel is not visible on that tab; the bootstrap cards stay on the same page but are not shown until Portrait mode |
| Failure that matters | Bootstrap cards exist and the user had Portrait mode open then left it | User views a non-Portrait tab | The Portrait panel is not visible and that tab’s own content remains what is shown (not the portrait stack) |
