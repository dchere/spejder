# ADR-0016: State of Denmark membership portal

Status: accepted

## Problem

Spejder already pulls positions from IT-DAY and from inbox sources. It does not fetch from the membership-gated State of Denmark careers site, so operators miss that board unless they copy jobs by hand.

## Intent

Add that portal under the operator’s own membership credentials, without making password paste the primary way in. Reuse the existing portal → ingest path so new rows join the same triage Spejder already runs (score, Places, and the rest). Turn the sync on and off from a Profile activation checkbox in the same spirit as IT-DAY.

## Decision

1. **Same portal → ingest path.** State of Denmark is another portal source on the existing sync path, not a second product ingest product. When the Profile activation checkbox is on, sync fetches that board and feeds discovered positions into the same ingest and later triage stages as other portals. When the checkbox is off, that portal is not fetched and not ingested for that sync.

2. **Browser login when the session is invalid.** Sync tries to fetch with the locally persisted membership session. If the session is missing or rejected, Spejder opens a real browser login for that site and waits until the operator completes login (or the wait ends without a usable session). On success, the session is persisted locally and reused on later syncs until it is no longer valid. Password paste into Spejder is not the primary auth path. This wait applies for attended sync and for unattended / background GUI sync alike — unattended sync does not skip or fail quietly when login is required.

3. **Widest listing filters at fetch.** Portal fetch uses the widest search filters the board allows by default. Spejder does not narrow region (or other product-default filters) at the portal. Narrowing and ranking happen afterward in Spejder triage.

4. **Listing discovery, detail enrichment.** Positions are discovered from listing pages. When a posting or detail page is available, Spejder enriches from that page — the same idea as other sources — then continues on the shared ingest path.

## Consequences

**Alternative that lost:** A separate ingest product for this board; password paste (or credential fields in Profile) as the primary auth path; skip or soft-fail when unattended sync needs login; narrow region or other filters at portal fetch as the product default; listing-only with no detail enrichment when detail pages exist.

**Why this wins:** One ingest path keeps triage, dedupe, and operator habits unified. Checkbox gating matches how IT-DAY is already turned on and off. Browser login plus a local reusable session matches how membership sites expect humans to sign in, without teaching Spejder the password. Wide fetch then Spejder triage matches the product’s existing “collect broadly, decide locally” habit. Listing-plus-detail enrichment keeps depth consistent with other sources. Forcing the login wait even when sync is unattended avoids silent gaps on a gated board.

**What this locks / rules out:**

- State of Denmark rides the existing portal → ingest path; a second product ingest path for this board is ruled out.
- Profile activation checkbox gates fetch/ingest for this portal (on = sync runs fetch/ingest for that portal; off = skip that portal for the sync).
- Primary auth is try session → open real browser login and wait → persist and reuse until invalid; password paste into Spejder is not the primary path.
- Unattended / background GUI sync that needs login still opens the browser and waits; skip-or-fail-quietly on that edge is ruled out.
- Default portal fetch uses the widest filters; narrowing region (or similar) at portal fetch as product default is ruled out; Spejder triage after ingest remains the place for ranking and place handling.
- Discovery from listings with enrichment from posting/detail pages when available; listing-only when detail is available is ruled out as the product default for this source.

## Scenarios

### S1 — Profile checkbox gates the portal

The operator turns the State of Denmark portal activation checkbox on or off in Profile. With it on, sync runs fetch/ingest for that portal (it is not skipped as disabled). With it off, that sync neither fetches nor ingests that portal.

### S2 — Valid session: wide fetch, enrich, ingest

The checkbox is on and a usable membership session is already available. Sync fetches with the widest default filters, discovers positions from listings, enriches from posting/detail pages when those pages are available, and ingests new rows on the same portal → ingest path used for other portals. An empty listing or a listing of only already-stored positions does not insert new rows; both still use that shared path.

### S3 — Invalid session: browser login, wait, persist, then fetch

The checkbox is on and the membership session is missing or rejected, whether sync is attended or unattended / background GUI. Sync opens a real browser login for the site, waits for the operator to complete login (or for the wait to end without a usable session), and on success persists the session locally for reuse. After a usable session exists, fetch and ingest continue as in S2. Password paste into Spejder is not required for this path. Unattended or background GUI sync that needs login still opens the real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure.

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
| Success | Attended or unattended/background GUI sync; checkbox on; session missing or rejected; operator completes browser login before the wait ends | Sync needs this portal | Real browser login opens; after login a usable session is persisted locally; fetch then proceeds with widest filters, listing discovery, detail enrichment when available, and shared portal → ingest |
| Failure that matters | Checkbox on; session missing or rejected; wait ends without a usable session | Sync needs this portal | No usable session is persisted from that wait; this portal does not ingest new rows on that attempt |
| Failure (unattended) | Unattended or background GUI sync; checkbox on; session missing or rejected | Sync needs this portal | Spejder opens real browser login and waits; it does not skip this portal or finish that portal step as a quiet no-login failure |
