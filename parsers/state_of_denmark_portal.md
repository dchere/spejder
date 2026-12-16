# spejder.parsers.state_of_denmark_portal

**Outcome record — State of Denmark membership portal** ([ADR-0016](../docs/adr/0016-state-of-denmark-membership-portal.md))

**Purpose:**
Default listing fetch, detail enrichment, and membership browser-login auth for the State of Denmark careers board. Spejder sync injects these when callers omit hermetic fakes.

**API:**
- `SOD_PORTAL_SOURCE` — stored `source` label (`State of Denmark`)
- `SOD_PORTAL_BASE` / `SOD_LOGIN_URL` / `SOD_JOBS_SEARCH_PATH` — board URLs
- `SOD_SESSION_FILENAME` — `state_of_denmark_session.json` (workspace-resolved via `resolve_user_path`)
- `SOD_LOGIN_WAIT_SECONDS` — **900** (15 minutes); plan default for operator login wait
- `MembershipSessionRejected` — raised on HTTP 401/403 or login-wall HTML during fetch
- `session_file_path()` / `load_persisted_session()` / `clear_persisted_session()` — local session JSON helpers
- `StateOfDenmarkMembershipAuth` — `open_browser_login` starts a **controlled** browser (Playwright Chromium when installed, else Chrome/Chromium with DevTools cookie harvest) → `wait_for_usable_session` polls harvested cookies until usable or wait ends → `persist_session` writes JSON with owner-only mode `0o600` and stops the browser. Cookie harvest prefers board/HubSpot auth domains (`careers.state-of-denmark.com`, `hubspot.com`, …) then falls back to all cookies. Password paste is not the primary path. Override Chrome binary with `SPEJDER_SOD_CHROME_PATH`.
- `default_membership_auth()` — factory with the 15‑minute wait default
- `runtime_membership_auth()` — shared GUI/CLI factory: under `unittest`, wait defaults to **0** (override with `SPEJDER_SOD_LOGIN_WAIT_SECONDS`); production uses `SOD_LOGIN_WAIT_SECONDS` unless that env var is set
- `fetch_listings(*, session, filters=None)` — job-search URL with board filters; parse listing links; may raise `MembershipSessionRejected` or `RuntimeError`
- `enrich_detail(entry, *, session)` — fetch detail/posting page and replace `raw_text` when available

**Context:**
Used as production defaults by `spejder.workflows.portal_sync.sync_state_of_denmark_portal` when `membership_auth` / `fetch_listings` / `enrich_detail` are omitted. Hermetic tests inject fakes instead; they do not open a real browser or read HubSpot passwords. GUI sync and `process_inbox` pass `runtime_membership_auth()` so unittest sniffing stays in one place.
