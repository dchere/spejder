# ADR-0016: State of Denmark membership portal

Status: accepted

Updated (in place, after user agreement): for State of Denmark, listing and detail are read from the controlled browser’s page content after the membership wall — that path **replaces** cookie harvest into a separate HTTP client as the product fetch. Cookie harvest failure alone does not skip the portal when board content can still be read from the browser. Spejder must not scrape the personalized default job-search land page; it uses the maximum-wide / cleared-filters search. Wrong page or load failure after past the wall is a clear fetch failure (not pretend success); a loaded wide listing with zero positions stays Empty. Detail unusable in the browser still discovers from the listing without that enrichment. Prior durable-profile and report sub-stage decisions stay except where they assumed cookie→HTTP as the successful fetch.

## Problem

Spejder already pulls positions from IT-DAY and from inbox sources. It does not fetch from the membership-gated State of Denmark careers site, so operators miss that board unless they copy jobs by hand.

When membership login is required, an attended sync can open a controlled browser that looks logged in while Spejder stays on a static “waiting for login” message and never obtains a usable session. Leading causes: a throwaway anonymous browser profile that does not keep a durable login, and OS security blocking session harvest so failures stay silent until the wait ceiling. Progress is easy to miss outside the terminal, especially in the report/dashboard.

Even after the operator is past the membership wall in a controlled browser, treating cookie harvest into a separate HTTP client as the successful product fetch is brittle: harvest or permission can fail while the browser already shows the board, and the site’s default post-login job search is personalized (for example a few picked categories for the current user), so grabbing that land page is not a wide board fetch.

## Intent

Add that portal under the operator’s own membership credentials, without making password paste the primary way in. Reuse the existing portal → ingest path so new rows join the same triage Spejder already runs (score, Places, and the rest). Turn the sync on and off from a Profile activation checkbox in the same spirit as IT-DAY.

Make attended membership login succeed with a durable controlled browser session. After login — or when a durable controlled browser session is already past the membership wall — Spejder reads listing and detail from that browser’s page content and continues on the shared ingest path. Cookie harvest into a separate HTTP client is not the product fetch path for this portal. When the wide listing page is wrong or fails to load after past the wall, surface a clear fetch failure instead of pretending success; a loaded wide listing with no positions is empty, not a fetch failure. While login is in progress, show what sub-stage is current in the report/dashboard (opening login, waiting for login, harvesting session). Fetch status appears only after the membership wall is cleared. Mid-wait board fetch stays out of scope.

## Decision

1. **Same portal → ingest path.** State of Denmark is another portal source on the existing sync path, not a second product ingest product. When the Profile activation checkbox is on, sync fetches that board and feeds discovered positions into the same ingest and later triage stages as other portals. When the checkbox is off, that portal is not fetched and not ingested for that sync.

2. **Browser login when the wall is not yet cleared — durable profile, browser page content as fetch, visible sub-stages.** Sync needs the operator past the membership wall in a controlled browser for this portal. If that is missing or rejected, Spejder opens a real controlled browser login for that site and waits until the operator completes login (or the wait ends without clearing the wall). That controlled browser uses a **persistent non-anonymous profile** so login can stick across the wait and later syncs; a throwaway anonymous profile is not the product default for this path. Password paste into Spejder is not the primary auth path. This wait applies for attended sync and for unattended / background GUI sync alike — unattended sync does not skip or fail quietly when login is required.

   **Replace (not fallback):** once past the membership wall (fresh login or a durable controlled browser session already past the wall), Spejder reads listing and detail from the controlled browser’s page content and continues on the shared ingest path. Cookie harvest into a separate HTTP client is **not** the successful product fetch path for this portal. Spejder may still persist enough session state to reopen the controlled browser later; that persistence is not a bridge to a separate HTTP fetch. Cookie harvest failure alone does **not** skip this portal when board content can still be read from the controlled browser.

   Ranked for this login-and-fetch path: **(P)** durable non-anonymous profile first; **(H)** when, after the membership wall is cleared, the wide listing is the wrong page or fails to load — that fetch attempt ends with a clear failure status visible in the report/dashboard (not pretend success; no new rows from invented content; `inserted_new` for this portal is 0 with no invented rows). A loaded wide listing with zero discoverable positions is Empty, not that failure. Cookie harvest or OS-permission failure that only blocks cookie harvest must not skip the portal solely for that reason when the browser content path can still supply the board; **(T)** while the pre-wall login wait runs, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session. Remaining-time cues are welcome when they fit; sub-stage visibility in the report is required. The fetch sub-stage appears only after the membership wall is cleared — not during the pre-wall login wait. Mid-wait board fetch is out of scope.

3. **Widest listing filters at fetch — including on the browser content path.** Portal fetch uses the widest search filters the board allows by default. After login, the site’s default job-search land page is personalized (for example a few picked categories for the current user). Spejder must **not** scrape that personalized default as the product listing. It must navigate to / grab from the maximum-wide / cleared-filters search already known as `…/job-search?search=&sector=all&jobtype=&region=&jobtitles=all`, so fetch is as wide as the board allows. Spejder does not narrow region (or other product-default filters) at the portal. Narrowing and ranking happen afterward in Spejder triage.

4. **Listing discovery, detail enrichment.** Positions are discovered from listing pages. When a posting or detail page is available, Spejder enriches from that page — the same idea as other sources — then continues on the shared ingest path. On this portal, those pages are read from the controlled browser’s page content (Decision 2), not via cookie→HTTP.

## Consequences

**Alternative that lost:** A separate ingest product for this board; password paste (or credential fields in Profile) as the primary auth path; skip or soft-fail when unattended sync needs login; narrow region or other filters at portal fetch as the product default; scraping the personalized default post-login job-search land page as the product listing; listing-only with no detail enrichment when detail pages exist; a throwaway anonymous controlled browser profile as the default for membership login; cookie harvest into a separate HTTP client as the successful product fetch for this portal (with browser content only as a fallback); skip the portal solely because cookies could not be harvested while the controlled browser could still supply board content; pretend success when the wall is cleared but the wide listing is the wrong page or fails to load; treating a loaded empty wide listing as a fetch failure; silent harvest or OS-permission failure that looks like a healthy wait until timeout when the wall never clears; login progress only on the terminal (or a single static opening line) with no current sub-stage in the report/dashboard; fetching the board during the login wait before the membership wall is cleared.

**Why this wins:** One ingest path keeps triage, dedupe, and operator habits unified. Checkbox gating matches how IT-DAY is already turned on and off. Browser login plus a durable controlled browser session matches how membership sites expect humans to sign in, without teaching Spejder the password. Reading listing and detail from the controlled browser’s page content after the wall is cleared avoids a brittle cookie→HTTP bridge that can fail while the board is already visible. Clear failure on wrong page or load failure, and Empty on a loaded zero-position listing, keep sync honest. Forcing the wide cleared-filters search (not the personalized land page) keeps “collect broadly, decide locally.” A durable non-anonymous profile makes attended login stick. Report/dashboard sub-stages make the wait operable. Listing-plus-detail enrichment keeps depth consistent with other sources. Forcing the login wait even when sync is unattended avoids silent gaps on a gated board. Holding board fetch until after the wall is cleared keeps auth and fetch ordered and avoids inventing mid-wait fetch.

**What this locks / rules out:**

- State of Denmark rides the existing portal → ingest path; a second product ingest path for this board is ruled out.
- Profile activation checkbox gates fetch/ingest for this portal (on = sync runs fetch/ingest for that portal; off = skip that portal for the sync).
- Primary auth is reach past the membership wall in a controlled browser (reuse durable session when already past the wall, otherwise open real controlled browser login and wait); password paste into Spejder is not the primary path.
- Controlled browser login for this portal uses a persistent non-anonymous profile by default; throwaway anonymous profile as the product default for this path is ruled out.
- Product listing/detail fetch for this portal is reading page content from the controlled browser after the wall is cleared; cookie harvest into a separate HTTP client as the successful product fetch path for this portal is ruled out.
- Cookie harvest failure alone does not skip this portal when board content can still be read from the controlled browser.
- Wrong page or load failure on the wide listing after past the wall ends that fetch with a clear failure status visible in the report/dashboard (`inserted_new` for this portal is 0; no invented rows) — pretend success is ruled out. A loaded wide listing with zero discoverable positions is Empty, not that failure.
- While the pre-wall login wait is in progress, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session; terminal-only or single static opening status for that wait is not enough. The fetch sub-stage appears only after the membership wall is cleared — not during the pre-wall login wait.
- Board fetch for this portal after a login wait starts only once the membership wall is cleared; mid-wait board fetch is out of scope.
- Unattended / background GUI sync that needs login still opens the browser and waits; skip-or-fail-quietly on that edge is ruled out.
- Default portal fetch uses the widest / cleared-filters search (`…/job-search?search=&sector=all&jobtype=&region=&jobtitles=all`); scraping the personalized default job-search land page as the product listing is ruled out; narrowing region (or similar) at portal fetch as product default is ruled out; Spejder triage after ingest remains the place for ranking and place handling.
- Discovery from listings with enrichment from posting/detail pages when available; listing-only when detail is available is ruled out as the product default for this source.

## Scenarios

### S1 — Profile checkbox gates the portal

The operator turns the State of Denmark portal activation checkbox on or off in Profile. With it on, sync runs fetch/ingest for that portal (it is not skipped as disabled). With it off, that sync neither fetches nor ingests that portal.

### S2 — Past the wall: wide browser-content fetch, enrich, ingest

The checkbox is on and the controlled browser is already past the membership wall (fresh login earlier in this sync, or a durable browser session already past the wall). Sync reads listing and detail from the controlled browser’s page content — not via cookie harvest into a separate HTTP client. It uses the maximum-wide / cleared-filters search (`…/job-search?search=&sector=all&jobtype=&region=&jobtitles=all`), not the personalized default job-search land page. It discovers positions from listings, enriches from posting/detail pages when those pages are available in the browser, and ingests new rows on the same portal → ingest path used for other portals. When a posting/detail page is not usable in the browser, the position is still discovered from the listing and continues without that detail enrichment. An empty loaded listing or a listing of only already-stored positions does not insert new rows; both still use that shared path. Wrong page or load failure on the wide listing is a clear fetch failure, not Empty. Cookie harvest failure alone does not skip this portal when board content can still be read from the browser.

### S3 — Wall not cleared: durable browser login, then browser-content fetch

The checkbox is on and the membership wall is not yet cleared for this portal, whether sync is attended or unattended / background GUI. Sync opens a real controlled browser login for the site using a persistent non-anonymous profile, waits for the operator to complete login (or for the wait to end without clearing the wall). On success past the wall, Spejder may persist enough session state to reopen the controlled browser later, then reads listing and detail from the controlled browser’s page content and continues as in S2. Password paste into Spejder is not required for this path. Unattended or background GUI sync that needs login still opens the real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure. If the browser already looks past the wall, Spejder reads board content from that browser — it does not skip the portal solely because cookies could not be harvested for a separate HTTP client.

### S4 — Login wait sub-stage in the report/dashboard

While sync is waiting on membership browser login for this portal and has not yet cleared the wall or hit a clear login failure, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session. A single static opening line for the whole wait is not enough. The fetch sub-stage appears only after the membership wall is cleared — not during the pre-wall login wait. When the wall never clears (wait ends without login) or Spejder cannot use the controlled browser to get past the wall, the report/dashboard shows a clear failure status for this portal login, not an in-progress login wait status.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | State of Denmark portal checkbox is on | Sync runs | Sync runs fetch/ingest for that portal (it is not skipped as disabled) |
| Failure that matters | State of Denmark portal checkbox is off | Sync runs | That portal is neither fetched nor ingested |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Checkbox on; controlled browser past the membership wall; maximum-wide / cleared-filters search page has at least one discoverable position not already stored; at least one of those has an available posting/detail page in the browser | Sync runs for this portal | Listing and detail are read from the controlled browser’s page content (not cookie→HTTP); fetch uses the maximum-wide / cleared-filters search, not the personalized default land page; that position is discovered from the listing; available posting/detail enrichment is applied; the new row enters via the same portal → ingest path as other portals |
| Empty | Checkbox on; controlled browser past the membership wall; the wide search listing is loaded and returns no discoverable positions | Sync runs for this portal | No new rows are ingested from this portal on that attempt; outcome is empty, not a fetch failure and not pretend success with invented rows |
| Second try | Checkbox on; controlled browser past the membership wall; the wide search listing returns only positions already stored from this portal | Sync runs for this portal | Those positions are not inserted again as new rows; sync still uses the shared portal → ingest path |
| Failure that matters | Checkbox on; controlled browser past the membership wall; the wide listing is the wrong page or fails to load | Sync runs for this portal | Clear failure status for this fetch (visible in the report/dashboard); no new rows from invented content; `inserted_new` for this portal is 0 with no invented rows |
| Conflict | Checkbox on; controlled browser past the membership wall; listing has a discoverable new position; posting/detail page is not usable in the browser | Sync runs for this portal | That position is still discovered from the listing and continues on the shared ingest path without that detail enrichment |
| Conflict | Checkbox on; controlled browser past the membership wall and shows usable board content; cookie harvest into a separate HTTP client fails or is blocked | Sync runs for this portal | This portal is not skipped solely because cookies could not be harvested; listing/detail still come from the controlled browser’s page content when usable |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Attended or unattended/background GUI sync; checkbox on; membership wall not yet cleared; controlled browser uses a persistent non-anonymous profile; operator completes browser login before the wait ends so the wall is cleared | Sync needs this portal | Real browser login opens using a persistent non-anonymous profile (not a throwaway anonymous profile); after the wall is cleared, listing and detail are read from the controlled browser’s page content (not cookie→HTTP as the successful fetch); fetch then proceeds with maximum-wide / cleared-filters search, listing discovery, detail enrichment when available, and shared portal → ingest |
| Failure that matters | Checkbox on; membership wall not yet cleared; wait ends without clearing the wall | Sync needs this portal | No successful browser-content fetch for this portal from that wait; this portal does not ingest new rows on that attempt; status is a clear login failure, not a healthy in-progress wait |
| Failure (unattended) | Unattended or background GUI sync; checkbox on; membership wall not yet cleared | Sync needs this portal | Spejder opens real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure |
| Conflict | Checkbox on; browser window already looks past the membership wall; cookie harvest for a separate HTTP client fails or is blocked | Sync needs this portal | Spejder does not skip this portal solely because cookies could not be harvested; it reads usable board content from the controlled browser when available and continues toward S2 |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Checkbox on; membership wall not yet cleared; login wait for this portal is in progress and has not yet failed | Operator views the report or dashboard during that wait | Report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session (not a single static opening line for the whole wait). The fetch sub-stage appears only after the membership wall is cleared — not during the pre-wall login wait |
| Failure that matters | Checkbox on; membership wall not yet cleared; wait ends without clearing the wall, or the controlled browser cannot be used to complete login | Operator views the report or dashboard | Report/dashboard shows a clear failure status for this portal login, not an in-progress login wait status |
