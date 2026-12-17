# spejder.parsers.state_of_denmark_portal

**Outcome record — State of Denmark membership portal** ([ADR-0016](../docs/adr/0016-state-of-denmark-membership-portal.md))

**Purpose:**
Default listing fetch, detail enrichment, and membership browser-login auth for the State of Denmark careers board. Spejder sync injects these when callers omit hermetic fakes.

**Operator-confirmed URLs (exact):**
1. Login open — `https://careers.state-of-denmark.com/_hcms/mem/login?redirect_url=/job-search` (`SOD_LOGIN_URL`; `redirect_url` is path `/job-search`, not an absolute widest-fetch URL and not old `/jobs/search`)
2. Default job search (post-login land) — `https://careers.state-of-denmark.com/job-search`
3. Widest / cleared filters (product fetch default) — `https://careers.state-of-denmark.com/job-search?search=&sector=all&jobtype=&region=&jobtitles=all` (`_search_url(None)` / `SOD_JOBS_SEARCH_PATH` + default query)

**API:**
- `SOD_PORTAL_SOURCE` — stored `source` label (`State of Denmark`)
- `SOD_PORTAL_BASE` / `SOD_JOBS_SEARCH_PATH` (`/job-search`) / `SOD_MEMBERSHIP_LOGIN_PATH` (`/_hcms/mem/login`) / `SOD_LOGIN_REDIRECT_PATH` (`/job-search`) — board base, listing path, HubSpot gate, login redirect path
- `SOD_LOGIN_URL` — exact operator login open (1); built as HubSpot gate + `?redirect_url=/job-search`
- `SOD_SESSION_FILENAME` — `state_of_denmark_session.json` (workspace-resolved via `resolve_user_path`)
- `SOD_BROWSER_PROFILE_DIRNAME` — `state_of_denmark_browser_profile` (durable Chromium user-data; not a temp dir)
- `SOD_LOGIN_WAIT_SECONDS` — **900** (15 minutes); plan default for operator login wait
- `MembershipSessionRejected` — raised on HTTP 401/403 or login-wall HTML during fetch
- `session_file_path()` / `load_persisted_session()` / `clear_persisted_session()` — local session JSON helpers
- `browser_profile_dir()` — workspace-resolved durable Chromium profile path
- `StateOfDenmarkMembershipAuth` — product default is a **persistent non-anonymous** profile (`persistent_profile=True`, `anonymous=False`, `user_data_dir` / `browser_profile_dir` → `browser_profile_dir()`). **Always-durable product path:** `open_browser_login` / Playwright / Chrome CDP always open on that workspace durable profile (`launch_persistent_context` / `--user-data-dir`); `persistent_profile` and `anonymous` are explicit markers for product defaults and hermetic asserts — flipping them does **not** switch open to a throwaway anonymous temp profile (ADR-0016 rules that out as the product default). `wait_for_usable_session` polls harvested cookies until usable or wait ends → `persist_session` writes JSON with owner-only mode `0o600` and stops the browser **without** deleting the durable profile. Leave-login gate (Playwright page URL and Chrome CDP `/json/list` alike): still on wall while URL contains `/_hcms/mem/login`; usable / cleared when the operator lands on job-search (2) or widest (3) with a usable session — bare `"/login" not in url` is too coarse and false-stuck on the membership path. **Harvest/permission failure (H):** cookie harvest helpers (`_harvest_playwright`, `_harvest_chrome_cdp`) propagate OS/DevTools/Playwright errors instead of swallowing them as `None`; when the page has already left the membership wall and harvest is unreachable or denied, `wait_for_usable_session` raises `RuntimeError` with `harvest/permission failure` immediately (same product language portal sync emits to the report/dashboard) — it does not keep looking like a healthy wait until the ceiling. Transient harvest errors while still on the login wall (or while the page URL is still unreadable during browser startup) keep polling. Cookie harvest prefers board/HubSpot auth domains (`careers.state-of-denmark.com`, `hubspot.com`, …) then falls back to all cookies. Password paste is not the primary path. Override Chrome binary with `SPEJDER_SOD_CHROME_PATH`.
- `default_membership_auth()` — factory with the 15‑minute wait default
- `runtime_membership_auth()` — shared GUI/CLI factory: uses `SOD_LOGIN_WAIT_SECONDS` by default; override with `SPEJDER_SOD_LOGIN_WAIT_SECONDS` (including intentional `0`). Positive wait keeps a positive poll interval (no `unittest`→0 sniff). Hermetic suites idle-patch `sync_state_of_denmark_portal` (or inject fakes); they do not rely on sniffing `unittest` to force wait `0`.
- `fetch_listings(*, session, filters=None)` — job-search URL with board filters; default (filters omitted) is exact widest URL (3); parse listing links; may raise `MembershipSessionRejected` or `RuntimeError`
- `enrich_detail(entry, *, session)` — fetch detail/posting page and replace `raw_text` when available

**Context:**
Used as production defaults by `spejder.workflows.portal_sync.sync_state_of_denmark_portal` when `membership_auth` / `fetch_listings` / `enrich_detail` are omitted. Hermetic tests inject fakes instead; they do not open a real browser or read HubSpot passwords. GUI sync and `process_inbox` pass `runtime_membership_auth()` so login-wait defaults stay in one place.
