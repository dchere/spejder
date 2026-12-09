# ADR-0011: Profile path validity ownership and cues

Status: accepted

Updated (in place, after user agreement): model path field rules split — translation model paths are empty-or-existing-directory; default model and language-checker model path stay empty-or-existing-file (no suffix tightening in Profile live validity).

## Problem

On Profile, path fields are easy to mistype. Feedback comes late. The user types path text and should see whether it is correct for that field. Without a single owner of path validity, other panels re-check the disk on their own and can disagree with how Spejder resolves relative paths and home shortcuts.

## Intent

Profile owns path validity so other panels do not re-check the disk. The user sees whether each path field is correct for that field’s rule. Actions that need a file or path ask Profile to re-check or give content at use time. Save stays blocked while any path-validity problem exists.

## Decision

1. **Profile owns path validity.** Profile checks path fields on load, when a field’s value changes or the user leaves it, and after save. Other panels query readiness flags only. They do not re-check the disk themselves. Continuous filesystem polling is ruled out.

2. **Use-time re-check.** When an action needs the file or path, it asks Profile to re-check or to give content (for the CV). Readiness flags are not a permanent guarantee that the file still exists. If a file vanishes between a ready flag and use time, the action does not succeed and a user-visible use-time error or hint is shown. Save’s path-validity gate still follows current readiness flags only.

3. **Save disable rule.** Save is disabled when there are no changes, or when there are path-validity problems to solve. While any path-validity problem exists, the path-validity gate disables Save (Save is not clickable even when dirty). When every path field is empty-or-valid and the Profile payload is dirty, Save is clickable — the path-validity gate does not disable Save. Confirm-and-warn-but-allow Save is ruled out.

4. **Invalid-only cues.** An invalid path shows a red border and a short reason under the field. Profile status reflects path-validity problems when they exist. Valid and empty fields look normal — no green-on-valid cue. Symmetric green/red and quiet-valid-only styling are ruled out.

5. **Startup lands on Profile when path problems exist.** After reading the profile, if any path-validity problem exists, the session opens on the Profile tab first, with status and field cues. Empty optional model paths alone do not count as problems and do not force that landing.

6. **Validate after Spejder path resolution.** Checks run on the path after Spejder resolves relative forms and home shortcuts. Client-only checks that can disagree with that resolve are ruled out.

7. **Path-validity scope for Save, status, and startup.** Problems that disable Save via the path-validity gate, drive Profile path status, or force startup on Profile are path-validity problems only — not every unrelated profile field error.

8. **Field rules.**
   - Inbox: must be an existing directory.
   - Database path: creatable file — parent must be creatable or writable; if something already exists at the path, it must be a file.
   - Report directory: creatable directory.
   - Career-alert artifacts directory: creatable directory.
   - Portrait path: creatable file — parent creatable; if something exists, it must be a file.
   - Default model and language-checker model path: empty is OK; if non-empty, must be an existing file. Whether a file opens as a model is a use-time concern later, not a live validity requirement. Live validity does not require a particular filename suffix.
   - Translation model paths: empty is OK; if non-empty, must be an existing directory. Whether a folder’s contents are a usable translation model is a use-time / init concern later, not a live validity requirement (same spirit as file-open-as-model for file model paths). A non-empty path that points at a file is invalid for these fields.
   - CV: empty is OK, or an existing readable non-empty text or PDF file — not a folder.

9. **Shared CV load is file-only.** A directory path is unusable for load. There is no merge-all corpus from a folder and no merged multi-file corpus. For a good CV file (existing readable non-empty text or PDF): the CV field looks normal; Skills sync-from-CV is enabled; Self-introduction Generate/Update includes that file’s CV text in the write input. For a directory CV: the field shows an invalid cue; Skills sync-from-CV stays disabled; Self-introduction Generate/Update omits the CV slice and continues when a usable Have exists, and refuses when Have is unusable — same omit-when-usable-Have / refuse-when-Have-unusable outcome as for an empty or otherwise unusable CV. No new Self-introduction rules beyond that. Prior product text that still describes a CV folder corpus is superseded when this ADR is accepted.

10. **Skills sync-from-CV follows Profile readiness.** Sync-from-CV is disabled when the CV is not readable. Hints cover empty CV and other unreadable cases. Enablement is driven by Profile readiness. The sync action itself does a last-minute re-check or content fetch from Profile.

## Consequences

**Alternative that lost:** Warn on Save but still allow it; show green on valid as well as red on invalid, or stay quiet until something else fails; let the client validate paths without Spejder resolve; let each tab re-check the filesystem; keep treating a CV folder as a merge-all corpus; poll the filesystem continuously for path changes.

**Why this wins:** One owner stops disagreeing checks. Invalid-only cues answer “is this path wrong for this field?” without celebrating every valid type-in. Save is disabled for no changes or for path-validity problems, so known-bad paths cannot be persisted while dirty-empty gating stays intact. Use-time re-check shows an observable error or hint when a file disappears after a ready flag. File-only CV load kills the folder corpus: a good file enables Skills and feeds Self-introduction write input; a directory stays invalid with Skills disabled and Self-introduction omit/refuse on Have.

**What this locks / rules out:**

- Profile is the sole owner of path-validity checks and readiness flags; other panels query flags only; no per-tab filesystem re-check; no continuous polling.
- Checks run after Spejder path resolution; client-only resolve that can disagree is ruled out.
- Save is disabled when there are no changes or when there are path-validity problems to solve; with path problems, Save is not clickable even when dirty; with every path empty-or-valid and a dirty payload, Save is clickable (path-validity gate does not disable Save); confirm-and-allow Save is ruled out.
- Cues are invalid-only (red border + short reason; Profile status when problems); valid/empty look normal; no green-on-valid.
- Startup with path-validity problems opens Profile first with status and cues; empty optional model paths alone do not force that or make the path-validity gate disable Save.
- Save/status/startup path problems are path-validity only.
- Field rules as listed in Decision (inbox directory; creatable db/portrait files; creatable report and artifacts dirs; default and language-checker model paths empty-or-existing-file; translation model paths empty-or-existing-directory; CV empty-or-readable non-empty text/PDF file).
- Shared CV load is file-only; a good CV file looks normal, enables Skills sync-from-CV, and is included as CV text in Self-introduction write input; a CV directory shows an invalid cue; Skills sync-from-CV stays disabled; Self-introduction Generate/Update omits the CV slice and continues when usable Have exists, and refuses when Have is unusable; no directory merge and no merged multi-file corpus; prior product text still describing a CV folder corpus is superseded when this ADR is accepted.
- Skills sync-from-CV enablement from Profile readiness; hints for empty and other unreadable; on vanish-after-ready, sync-from-CV does not succeed and a user-visible use-time error or hint is shown; Save’s path-validity gate still follows current readiness flags only.

## Scenarios

### S1 — Path field cue after leave or change

The user edits a Profile path field, then leaves it or the value is checked after change. An invalid value shows a red border and a short reason under the field. Empty-or-valid values look normal (no green-on-valid). Checks use the path after Spejder resolution.

### S2 — Save gated by path readiness

Save is disabled when there are no changes or when there are path-validity problems to solve. While any path-validity problem exists, Save is not clickable even when the payload is dirty. When every path field is empty-or-valid and the payload is dirty, Save is clickable — the path-validity gate does not disable Save. When every path field is empty-or-valid and the payload is not dirty (no changes), Save is not clickable (Empty). Unrelated non-path profile errors do not count as path-validity problems for this gate. Confirm-and-allow Save is not offered.

### S3 — Startup with path problems lands on Profile

After reading the profile at startup, if any path-validity problem exists, the session opens on the Profile tab first, with Profile status and invalid field cues. Empty optional model paths alone do not force that landing.

### S4 — Skills sync-from-CV readiness and use-time re-check

Skills sync-from-CV is disabled when Profile reports the CV is not readable (including empty), with a hint for empty and for other unreadable cases. When Profile reports the CV ready, sync is enabled. On the sync action, Skills asks Profile for a last-minute re-check or content. If the file vanished since readiness, sync-from-CV does not succeed and a user-visible use-time error or hint is shown; Save’s path-validity gate still follows current readiness flags only.

### S5 — CV directory invalid and unusable for load

A good CV file (existing readable non-empty text or PDF) looks normal on Profile, enables Skills sync-from-CV, and is included as CV text in Self-introduction Generate/Update write input. A CV path that points at a directory is invalid for the Profile cue; Skills sync-from-CV stays disabled; Self-introduction Generate/Update omits the CV slice and continues when a usable Have exists, and refuses when Have is unusable. No directory merge and no merged multi-file corpus is produced.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A path field’s value is empty-or-valid for that field’s rule after Spejder resolution | User leaves the field or the value is checked after change | Field looks normal (no red border, no reason under the field, no green-on-valid) |
| Failure that matters | A path field’s value is invalid for that field’s rule after Spejder resolution | User leaves the field or the value is checked after change | Field shows a red border and a short reason under the field; Profile status reflects path-validity problems |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Every path field is empty-or-valid under its rule (optional model paths may be empty); the Profile payload is dirty | User views Profile Save | Save is clickable; the path-validity gate does not disable Save |
| Empty | Every path field is empty-or-valid; the Profile payload is not dirty (no changes) | User views Profile Save | Save is not clickable |
| Failure that matters | At least one path field has a path-validity problem; the Profile payload is dirty | User views Profile Save | Path-validity gate disables Save; Save is not clickable even though dirty; confirm-and-allow Save is not offered |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | After reading the profile, at least one path-validity problem exists | Session starts | Session opens on the Profile tab first; Profile status and invalid field cues are shown for those path problems |
| Empty | After reading the profile, optional model paths are empty and no path-validity problem exists | Session starts | Session does not force landing on Profile for path-validity reasons |
| Failure that matters | After reading the profile, path-validity problems exist and unrelated non-path profile field errors also exist | Session starts | Session opens on Profile first; status and cues used for this landing reflect path-validity problems only, not those unrelated field errors |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Profile readiness reports the CV readable (non-empty text or PDF file) | User views Skills sync-from-CV | Sync-from-CV is enabled |
| Success | Profile readiness reports the CV readable | User runs sync-from-CV | Skills asks Profile for last-minute re-check or content; sync proceeds from that content when the re-check succeeds |
| Empty | Profile readiness reports the CV empty | User views Skills sync-from-CV | Sync-from-CV is disabled; an empty-CV hint is shown |
| Failure that matters | Profile readiness reports the CV not readable for a reason other than empty | User views Skills sync-from-CV | Sync-from-CV is disabled; a hint for that unreadable case is shown |
| Failure that matters | Profile readiness had reported the CV ready, but the file is gone at use time | User runs sync-from-CV | Sync-from-CV does not succeed; a user-visible use-time error or hint is shown; Save’s path-validity gate still follows current readiness flags only |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Success | CV path is an existing readable non-empty text or PDF file | User views the CV field and Skills sync-from-CV | CV field looks normal; Skills sync-from-CV is enabled; no directory merge and no merged multi-file corpus is produced |
| Success | CV path is an existing readable non-empty text or PDF file | User runs Self-introduction Generate or Update | That file’s CV text is included in the write input; no merged multi-file corpus is produced |
| Failure that matters | CV path points at a directory | User leaves the CV field or the value is checked after change | CV field shows invalid cue (red border + short reason); directory is not treated as valid |
| Failure that matters | CV path points at a directory; usable Have exists | User runs Self-introduction Generate or Update | CV slice is omitted; Generate/Update continues; Skills sync-from-CV stays disabled; no merged multi-file corpus is produced |
| Failure that matters | CV path points at a directory; Have is unusable | User runs Self-introduction Generate or Update | Generate/Update refuses; Skills sync-from-CV stays disabled; no merged multi-file corpus is produced |
