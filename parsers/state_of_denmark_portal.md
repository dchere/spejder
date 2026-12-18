# spejder.parsers.state_of_denmark_portal

**Outcome record — State of Denmark membership portal** ([ADR-0016](../docs/adr/0016-state-of-denmark-membership-portal.md))

**Product constraint (ADR-0016):** Optional controlled-browser tools are SoD-only; when the SoD flag is on, extended prerequisites are checked before login — missing tools → report/dashboard warning (install or turn SoD off), skip SoD only, no login window. Listing/detail product fetch is controlled browser page content after the membership wall (URL 3 widest / cleared-filters), not cookie harvest into a separate HTTP client. Cookie harvest failure alone must not skip the portal when board content can still be read from the browser. URL 2 is the personalized post-login land page — not the product listing. Persist session only as optional reopen aid, not as the HTTP fetch bridge.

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
- `MembershipSessionRejected` — raised when board page content still shows the membership login wall (product fetch is browser page content; there is no cookie→HTTP 401/403 client path)
- `session_file_path()` / `load_persisted_session()` / `clear_persisted_session()` — local session JSON helpers; **`load_persisted_session` returns a reopen aid only** (flags/cookies; strips live `browser`/`page`/`chrome_cdp_port`/`page_content`) — never a fetch-ready live page-content session
- `session_has_live_page_content(session)` — true when session has injectable `page_content`, live Playwright handles, or a reachable in-process CDP port (disk ports alone are not live)
- `browser_profile_dir()` — workspace-resolved durable Chromium profile path
- `controlled_browser_tools_ready()` — **detect only, never launches**: true when Playwright is importable or a Chrome/Chromium binary is available (same choices as `open_browser_login`). SoD-only optional tools — not a hard dep for every Spejder install. Called by `sync_state_of_denmark_portal` after the profile checkbox gate and before login/reopen
- `StateOfDenmarkMembershipAuth` — product default is a **persistent non-anonymous** profile (`persistent_profile=True`, `anonymous=False`, `user_data_dir` / `browser_profile_dir` → `browser_profile_dir()`). **Always-durable product path:** `open_browser_login` / Playwright / Chrome CDP always open on that workspace durable profile (`launch_persistent_context` / `--user-data-dir`); `persistent_profile` and `anonymous` are explicit markers for product defaults and hermetic asserts — flipping them does **not** switch open to a throwaway anonymous temp profile (ADR-0016 rules that out as the product default). Leave-login gate (Playwright page URL and Chrome CDP `/json/list` alike): still on wall while URL contains `/_hcms/mem/login`; wall cleared when the operator lands on job-search (2) or widest (3) — bare `"/login" not in url` is too coarse and false-stuck on the membership path. CDP tab pick prefers a **past-wall** board-host tab over restored login tabs (avoids false-None reopen). After the wall is cleared, product listing/detail are read from controlled browser page content on URL (3); optional `persist_session` writes reopen aid only (owner-only mode `0o600`; strips live handles/ports) — not a bridge to a separate HTTP fetch and not itself fetch-ready. **`reopen_for_board_fetch`** opens the durable profile onto the widest URL (3); if past the wall, returns a live page-content session; if still on the login wall, returns `None` so sync re-enters open → wait. Cookie harvest failure alone must not skip the portal when board content can still be read from the browser (ADR-0016). Wait that never clears the wall ends with a clear login failure (report/dashboard), not a healthy wait until the ceiling. Password paste is not the primary path. Override Chrome binary with `SPEJDER_SOD_CHROME_PATH`.
- `default_membership_auth()` — factory with the 15‑minute wait default
- `runtime_membership_auth()` — shared GUI/CLI factory: uses `SOD_LOGIN_WAIT_SECONDS` by default; override with `SPEJDER_SOD_LOGIN_WAIT_SECONDS` (including intentional `0`). Positive wait keeps a positive poll interval (no `unittest`→0 sniff). Hermetic suites idle-patch `sync_state_of_denmark_portal` (or inject fakes); they do not rely on sniffing `unittest` to force wait `0`.
- `fetch_listings` / listing helpers — product path reads the widest URL (3) from controlled browser page content after the wall (`_html_from_browser_page` via Playwright page / Chrome CDP / injected `page_content`); must not use personalized URL (2) as the product listing; must not cookie→HTTP; wrong page or load failure → clear fetch failure; loaded empty listing → Empty
- `enrich_detail` — enrich from posting/detail page content in the browser when available (same browser-content helper); if detail is not usable, keep the listing entry on the shared ingest path without that enrichment
- `wait_for_usable_session` — once past the membership wall, returns a `browser_page_content` session with live handles (optional cookies as reopen aid only); cookie harvest failure alone does not block that return when the wall is cleared

**Context:**
Used as production defaults by `spejder.workflows.portal_sync.sync_state_of_denmark_portal` when `membership_auth` / `fetch_listings` / `enrich_detail` are omitted. Hermetic tests inject fakes instead; they do not open a real browser or read HubSpot passwords. GUI sync and `process_inbox` pass `runtime_membership_auth()` so login-wait defaults stay in one place.
