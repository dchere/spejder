# ADR-0016: State of Denmark membership portal

Status: accepted

Updated (in place, after user agreement): attended membership login uses a durable non-anonymous controlled browser profile first; harvest and OS permission failures are surfaced clearly (especially in the report/dashboard) instead of a healthy-looking wait until timeout; while login is in progress the report/dashboard shows which sub-stage is current (opening login / waiting for login / harvesting session). Fetch status appears only after a usable session exists. Mid-wait board fetch stays out of scope.

## Problem

Spejder already pulls positions from IT-DAY and from inbox sources. It does not fetch from the membership-gated State of Denmark careers site, so operators miss that board unless they copy jobs by hand.

When membership login is required, an attended sync can open a controlled browser that looks logged in while Spejder stays on a static “waiting for login” message and never obtains a usable session. Leading causes: a throwaway anonymous browser profile that does not keep a durable login, and OS security blocking session harvest so failures stay silent until the wait ceiling. Progress is easy to miss outside the terminal, especially in the report/dashboard.

## Intent

Add that portal under the operator’s own membership credentials, without making password paste the primary way in. Reuse the existing portal → ingest path so new rows join the same triage Spejder already runs (score, Places, and the rest). Turn the sync on and off from a Profile activation checkbox in the same spirit as IT-DAY.

Make attended membership login succeed with a durable controlled browser session. When harvest or OS permission blocks a usable session, surface that clearly — especially in the report/dashboard — instead of a silent spin. While login is in progress, show what sub-stage is current in the report/dashboard (opening login, waiting for login, harvesting session). Fetch status appears only after a usable session exists.

## Decision

1. **Same portal → ingest path.** State of Denmark is another portal source on the existing sync path, not a second product ingest product. When the Profile activation checkbox is on, sync fetches that board and feeds discovered positions into the same ingest and later triage stages as other portals. When the checkbox is off, that portal is not fetched and not ingested for that sync.

2. **Browser login when the session is invalid — durable profile, clear harvest failure, visible sub-stages.** Sync tries to fetch with the locally persisted membership session. If the session is missing or rejected, Spejder opens a real controlled browser login for that site and waits until the operator completes login (or the wait ends without a usable session). That controlled browser uses a **persistent non-anonymous profile** so login can stick across the wait and later syncs; a throwaway anonymous profile is not the product default for this path. On success, Spejder harvests a usable session, persists it locally, and reuses it on later syncs until it is no longer valid. Password paste into Spejder is not the primary auth path. This wait applies for attended sync and for unattended / background GUI sync alike — unattended sync does not skip or fail quietly when login is required.

   Ranked for this login path: **(P)** durable non-anonymous profile first; **(H)** when harvest cannot reach the browser or OS permission blocks it — including when the browser window already looks logged in — Spejder ends that portal login attempt with a harvest/permission failure status visible in the report/dashboard (distinct from any in-progress login wait status), and does not keep looking like a healthy wait until the ceiling; **(T)** while the pre-session login wait runs, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session. Remaining-time cues are welcome when they fit; sub-stage visibility in the report is required. The fetch sub-stage appears only after a usable session exists — not during the pre-session login wait. Mid-wait board fetch is out of scope.

3. **Widest listing filters at fetch.** Portal fetch uses the widest search filters the board allows by default. Spejder does not narrow region (or other product-default filters) at the portal. Narrowing and ranking happen afterward in Spejder triage.

4. **Listing discovery, detail enrichment.** Positions are discovered from listing pages. When a posting or detail page is available, Spejder enriches from that page — the same idea as other sources — then continues on the shared ingest path.

## Consequences

**Alternative that lost:** A separate ingest product for this board; password paste (or credential fields in Profile) as the primary auth path; skip or soft-fail when unattended sync needs login; narrow region or other filters at portal fetch as the product default; listing-only with no detail enrichment when detail pages exist; a throwaway anonymous controlled browser profile as the default for membership login; silent harvest or OS-permission failure that looks like a healthy wait until timeout; login progress only on the terminal (or a single static opening line) with no current sub-stage in the report/dashboard; fetching the board during the login wait before a usable session exists.

**Why this wins:** One ingest path keeps triage, dedupe, and operator habits unified. Checkbox gating matches how IT-DAY is already turned on and off. Browser login plus a local reusable session matches how membership sites expect humans to sign in, without teaching Spejder the password. A durable non-anonymous profile makes attended login stick instead of looking signed-in in a disposable window Spejder cannot reuse. Clear harvest/permission failure and report/dashboard sub-stages make the wait operable instead of a silent spin. Wide fetch then Spejder triage matches the product’s existing “collect broadly, decide locally” habit. Listing-plus-detail enrichment keeps depth consistent with other sources. Forcing the login wait even when sync is unattended avoids silent gaps on a gated board. Holding board fetch until after a usable session keeps auth and fetch ordered and avoids inventing mid-wait fetch.

**What this locks / rules out:**

- State of Denmark rides the existing portal → ingest path; a second product ingest path for this board is ruled out.
- Profile activation checkbox gates fetch/ingest for this portal (on = sync runs fetch/ingest for that portal; off = skip that portal for the sync).
- Primary auth is try session → open real controlled browser login and wait → harvest and persist and reuse until invalid; password paste into Spejder is not the primary path.
- Controlled browser login for this portal uses a persistent non-anonymous profile by default; throwaway anonymous profile as the product default for this path is ruled out.
- Harvest or OS-permission failure that blocks a usable session ends that portal login attempt with a harvest/permission failure status visible in the report/dashboard (distinct from any in-progress login wait status); looking like a healthy wait until timeout for that failure is ruled out.
- While the pre-session login wait is in progress, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session; terminal-only or single static opening status for that wait is not enough. The fetch sub-stage appears only after a usable session exists — not during the pre-session login wait.
- Board fetch for this portal after a login wait starts only once a usable session exists; mid-wait board fetch is out of scope.
- Unattended / background GUI sync that needs login still opens the browser and waits; skip-or-fail-quietly on that edge is ruled out.
- Default portal fetch uses the widest filters; narrowing region (or similar) at portal fetch as product default is ruled out; Spejder triage after ingest remains the place for ranking and place handling.
- Discovery from listings with enrichment from posting/detail pages when available; listing-only when detail is available is ruled out as the product default for this source.

## Scenarios

### S1 — Profile checkbox gates the portal

The operator turns the State of Denmark portal activation checkbox on or off in Profile. With it on, sync runs fetch/ingest for that portal (it is not skipped as disabled). With it off, that sync neither fetches nor ingests that portal.

### S2 — Valid session: wide fetch, enrich, ingest

The checkbox is on and a usable membership session is already available. Sync fetches with the widest default filters, discovers positions from listings, enriches from posting/detail pages when those pages are available, and ingests new rows on the same portal → ingest path used for other portals. An empty listing or a listing of only already-stored positions does not insert new rows; both still use that shared path.

### S3 — Invalid session: durable browser login, harvest, persist, then fetch

The checkbox is on and the membership session is missing or rejected, whether sync is attended or unattended / background GUI. Sync opens a real controlled browser login for the site using a persistent non-anonymous profile, waits for the operator to complete login (or for the wait to end without a usable session), and on success harvests and persists the session locally for reuse. After a usable session exists, fetch and ingest continue as in S2. Password paste into Spejder is not required for this path. Unattended or background GUI sync that needs login still opens the real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure. If the browser already looks logged in but harvest cannot reach the browser (for example OS permission blocks it), Spejder surfaces that failure clearly — especially in the report/dashboard — and does not keep presenting a healthy wait until the ceiling.

### S4 — Login wait sub-stage in the report/dashboard

While sync is waiting on membership browser login for this portal and has not yet hit a harvest or permission failure, the report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session. A single static opening line for the whole wait is not enough. The fetch sub-stage appears only after a usable session exists — not during the pre-session login wait. When harvest or OS permission blocks a usable session, the report/dashboard shows a harvest/permission failure status for this portal login, not an in-progress login wait status.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | State of Denmark portal checkbox is on | Sync runs | Sync runs fetch/ingest for that portal (it is not skipped as disabled) |
| Failure that matters | State of Denmark portal checkbox is off | Sync runs | That portal is neither fetched nor ingested |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Checkbox on; usable session; listing has at least one discoverable position not already stored; at least one of those has an available posting/detail page | Sync runs for this portal | Fetch uses widest default filters; that position is discovered from the listing; available posting/detail enrichment is applied; the new row enters via the same portal → ingest path as other portals |
| Empty | Checkbox on; usable session; listing returns no positions | Sync runs for this portal | No new rows are ingested from this portal on that attempt |
| Second try | Checkbox on; usable session; listing returns only positions already stored from this portal | Sync runs for this portal | Those positions are not inserted again as new rows; sync still uses the shared portal → ingest path |
| Failure that matters | Checkbox on; usable session available; listing returns positions but a posting/detail page that should enrich one position is unavailable or fails | Sync runs for this portal | That position is still discovered from the listing and continues on the shared ingest path without that detail enrichment |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Attended or unattended/background GUI sync; checkbox on; session missing or rejected; controlled browser uses a persistent non-anonymous profile; operator completes browser login before the wait ends; harvest obtains a usable session | Sync needs this portal | Real browser login opens using a persistent non-anonymous profile (not a throwaway anonymous profile); a usable session is harvested and persisted locally; fetch then proceeds with widest filters, listing discovery, detail enrichment when available, and shared portal → ingest |
| Failure that matters | Checkbox on; session missing or rejected; browser window already looks logged in; harvest cannot reach the browser or OS permission blocks harvest | Sync needs this portal | Sync ends that portal login attempt with a harvest/permission failure status visible in the report/dashboard (distinct from any in-progress login wait status); no usable session is persisted from that failure; this portal does not ingest new rows on that attempt |
| Timeout | Checkbox on; session missing or rejected; wait ends without a usable session and without a surfaced harvest/permission failure | Sync needs this portal | No usable session is persisted from that wait; this portal does not ingest new rows on that attempt |
| Failure (unattended) | Unattended or background GUI sync; checkbox on; session missing or rejected | Sync needs this portal | Spejder opens real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Checkbox on; session missing or rejected; login wait for this portal is in progress and has not yet failed harvest or permission | Operator views the report or dashboard during that wait | Report/dashboard shows the current login sub-stage as exactly one of: opening login, waiting for login, harvesting session (not a single static opening line for the whole wait). The fetch sub-stage appears only after a usable session exists — not during the pre-session login wait |
| Failure that matters | Checkbox on; session missing or rejected; harvest cannot reach the browser or OS permission blocks harvest during that login wait | Operator views the report or dashboard | Report/dashboard shows a harvest/permission failure status for this portal login, not an in-progress login wait status |
