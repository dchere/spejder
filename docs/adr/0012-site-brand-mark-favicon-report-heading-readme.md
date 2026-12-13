# ADR-0012: Site brand mark — shared favicon, report heading mark, quiet README illustration

Status: accepted

Updated (in place, after user agreement): README S3 is a centered first-row high-resolution true-transparent illustration, then the product name as the title, then the one-line pitch — not inline on the title line, not a pixelated downsample, still not a first-viewport hero. Report heading mark unchanged.

## Problem

Spejder has a chosen brand picture, but the GUI/report HTML surfaces and the user-facing package README do not show a site brand mark. Browser tabs for the served dashboard and report pages have no product favicon. The report heading row is text-only. The README has no quiet illustration from that brand asset. Leaving the only usable copy outside the repository (for example under editor assets) means installs and clones cannot show the mark.

## Intent

One brand mark ships with the product and appears in three quiet places: the browser tab icon for served dashboard and report HTML, a small mark at the start of the report heading row before the report title text, and a high-resolution true-transparent illustration on its own centered first row of the user-facing README, above the product name and one-line pitch (supporting mark, not a first-viewport hero).

## Decision

1. **One product brand asset set in the repository.** Brand image files live in the Git repository (not only outside under editor assets). They are served or referenced from an in-repo static location that ships with the product. Forms suitable for a browser tab icon and for a README illustration stay in that set so dashboard, report, and README can all use the same brand without fetching anything external at runtime.
2. **Shared site favicon.** Every HTML page the GUI server serves for the dashboard and for the report uses the same site favicon — one icon for those surfaces, not a different mark per page.
3. **Report heading mark.** On the report page heading row, a small brand mark appears at the start of the row, immediately before the visible report title text (the usual “Positions Report” heading). The mark is subordinate to that text: it does not replace the title and is not a large hero.
4. **README illustration on its own first row.** The user-facing package README opens with a centered first row that is only the brand illustration, then the product name as the title, then the one-line pitch. The illustration is not inline on the title line. The mark is a high-resolution true-transparent image in the same punched-through family as the browser tab icon (not an opaque filled dump, not a pixelated downsample of a tiny tab-sized source). It is a supporting visual, not a dominant first-screen hero that overpowers the product name or opening text. The illustration does not replace the name or the opening pitch. The report heading mark is unchanged.
5. **Usability without the image bytes.** Heading text, page controls, and README prose must remain fully usable if a brand image request fails or static brand files are absent from a broken open. The mark is chrome, not a gate.

## Consequences

**Alternative that lost:** Use the brand only in the README, or only as a favicon, or only beside the report title; or keep the master file only outside the repository and link or paste from editor assets; or make the README a large hero with the brand as the first-viewport dominant image; or put the illustration inline on the product-name title line; or use a tiny downsampled mark that looks pixelated; or use an opaque filled dump instead of the true transparent mark; or treat a missing image as a hard failure that blanks the heading or blocks the page.

**Why this wins:** One brand set committed in the repository gives the same recognition on tab, report chrome, and docs without three unrelated pictures. Shared favicon matches how operators move between dashboard and report under one server. A small pre-title mark on the report and a centered first-row README illustration keep the brand present without fighting the report title or the product name. High-resolution true transparency matches the tab-icon family so the mark sits on the page background sharply, not as a leftover filled dump or a pixelated downsample. Requiring static brand files in the repository removes the “only copy under editor assets” failure; treating a missing image as soft keeps pages usable when someone opens HTML without those files.

**What this locks / rules out:**

- Brand image files for favicon, report heading mark, and README illustration live in the Git repository and are served or referenced from an in-repo static location that ships with the product; an editor-only assets location must not be the sole copy.
- Dashboard and report HTML from the GUI server share one favicon; per-page different tab icons for those surfaces are out of scope.
- Report heading row: small mark before the report title text; mark does not replace or outrank “Positions Report” (or that report’s usual title string).
- README: centered first row is the high-resolution true-transparent brand illustration (same punched-through family as the browser tab icon); product name as the title and one-line pitch follow as readable prose below, not on the same line as the illustration; not an opaque filled dump; not a pixelated downsample; not a full-bleed or first-viewport hero that dominates the product name; the illustration does not replace the name or the opening pitch. Report heading mark stays as already decided.
- Missing or failed brand image must not remove the report title text, must not block dashboard/report use, and must not leave the README without its prose (name and opening pitch remain); broken-image chrome must not become the primary content of the heading row.
- Does not reopen portrait panel title rules, bootstrap card chrome, or other accepted GUI chrome records.

## Scenarios

### S1 — Shared favicon on served dashboard and report

The operator opens a dashboard or report HTML page from the GUI server and looks at the browser tab icon.

### S2 — Small brand mark before the report title

The operator opens the report page and looks at the heading row that shows the report title.

### S3 — Centered first-row illustration on the package README

The operator opens the user-facing package README and looks at the top: a centered illustration on its own first row, then the product name as the title, then the one-line pitch.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The GUI server is serving dashboard and report HTML with product brand favicon files present | User opens a dashboard page and a report page from that server | Both pages’ HTML declare the same site-favicon resource (one shared product brand favicon target, not two different favicon targets) |
| Failure that matters | Dashboard or report HTML is opened but the favicon file is missing or the favicon request fails | User uses that page | The page body remains fully usable (navigation and content still work); absence of a tab icon does not blank the page or replace the main heading |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Report page is served with the product brand mark available | User views the report heading row | The heading row contains a brand-mark image (or equivalent mark element) immediately before the visible report title text; that title text is present and equals the usual report heading (including “Positions Report” when that is the title); the mark does not replace the title text |
| Failure that matters | Report page is open but the heading brand image is missing or fails to load | User views the report heading row | The report title text remains present in the heading row and equals the usual report heading; the heading row is not left with only a failed or missing image and no title text |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The product distribution includes a high-resolution true-transparent README brand illustration (same punched-through family as the browser tab icon) | User opens the user-facing package README | The README’s first row is a centered high-resolution true-transparent brand illustration (same punched-through family as the browser tab icon, not an opaque filled dump, not a pixelated downsample); the product name as the title and the one-line opening pitch follow as readable prose below that row, not on the same line as the illustration; the illustration does not replace the name or the opening pitch; the illustration is not a first-viewport dominant hero |
| Failure that matters | README is read but the illustration file is absent | User reads the README | All README prose remains readable; the product name as the title and the opening pitch remain present and are not blanked; missing illustration does not replace or remove that name or opening |
