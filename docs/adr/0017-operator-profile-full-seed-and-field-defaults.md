# ADR-0017: Operator profile full seed and field defaults

Status: accepted

## Problem

The operator’s first on-disk profile can be created from several places (init, sync, learning, GUI save, and similar). Today a load can use the bundled seed only in memory, while a later first write can treat a missing file as empty and persist a thin profile built from code field defaults alone. That first file then lacks the full starting template operators expect. Without one rule for “first write,” seed and schema also drift: keys go missing or stay stale, and ownership of keep-current is unclear. Companion wording that describes ordinary load as merging the operator file over the seed can disagree with the real gap-fill rule.

## Intent

Every first write of the operator profile uses one full seed that matches the current starting template. On an existing profile, code field defaults are the safety net for missing keys — ordinary load does not re-merge from the seed. Load with no file may use the seed in memory without creating a file. Keep-current is enforced by a test gate and owned in the configuration companion note, which must state the same gap-fill rule.

## Decision

1. **Two layers, different jobs.** Keep both: a package **full seed** artifact as the operator starting template (used for first write and for in-memory load when no file exists), and **code field defaults** as the safety net for missing keys on an **existing** profile. Ordinary load of an existing profile fills missing keys from code field defaults; it does **not** re-merge from the seed. The seed is not a curated subset of fields; it is the full starting template aligned with current product functionality. The configuration companion note must match this rule and must not keep an outdated “operator file merges over seed” story for ordinary load.

2. **First write is always the full seed.** The first time the operator profile is written to disk—init, sync, learning, GUI save, or any other entry—the written file is the full seed (with any intentional edits for that action layered on top). A thin first profile that is only code field defaults is forbidden. Init writes the full seed.

3. **Load without a file does not create one.** When no profile file exists, load may apply the full seed in memory. That read path must not create a profile file. Creating a file is a write path and therefore follows the full-seed first-write rule.

4. **Field defaults never authorize a thin first file.** Filling missing keys from code field defaults when an existing profile is incomplete is allowed. Reloading a missing file as empty and then saving that empty or defaults-only shape as the first profile is not.

5. **Report does not create the profile; saves do.** Generating report HTML alone must not create an operator profile file. Actions that persist the profile do create or update it, and a first persist uses the full seed.

6. **Places are not in the seed.** Place data lives in the database, not in the profile seed or as seed-owned starting rows.

7. **Keep-current has two owners.** A test gate requires that the full seed’s keys match the starting-template profile schema: every expected key is present, and no stale keys remain. The configuration companion note owns documenting that duty, the two-layer rule, and gap-fill from code field defaults on existing profiles (not seed re-merge on ordinary load).

## Consequences

**Alternative that lost:** Use only code field defaults for first write (or a curated partial seed); let learning/sync recreate a thin file after an in-memory seed load; re-merge from the seed on ordinary load of an existing profile; treat report generation as an implicit profile create; put place starting data in the seed; rely on notes alone or tests alone for seed/schema alignment; leave companion notes saying the operator file merges over the seed for gap-fill.

**Why this wins:** One full seed gives every entry the same operator starting template. Code field defaults protect incomplete existing files without becoming the first-write source and without silently re-applying seed values on every load. In-memory load stays cheap and side-effect free. Report stays read-side for profile creation. Places stay in the database. A failing key gate plus companion-note ownership catches drift and keeps the gap-fill story aligned with the product lock.

**What this locks / rules out:**

- Both layers stay: full package seed + code field defaults as missing-key safety net on existing profiles only.
- Ordinary load of an existing profile fills gaps from code field defaults; re-merge from the seed on that path is out.
- The configuration companion note must state that gap-fill rule and must not keep a merge-over-seed ordinary-load story.
- One full seed only; curated subset seeds for first write are out.
- Every first on-disk write of the operator profile must use the full seed; thin field-defaults-only first profiles are forbidden.
- Init writes the full seed.
- Load with no file may use the seed in memory and must not create a profile file.
- Report HTML generation alone must not create a profile file; profile saves may.
- Places are database-owned, not part of the profile seed.
- Keep-current requires both a seed-key test gate (present, no stale) and configuration companion-note ownership; dropping either is out.

## Scenarios

### S1 — Init writes the full seed

The operator creates a first profile with init. After that first write, the on-disk profile matches the full seed’s keys and values (init has no intentional key changes). When code field defaults differ from the seed, the on-disk profile must not equal code field defaults alone.

### S2 — First write from any other entry uses the full seed

The profile file is missing. Sync, learning, GUI save, or another persist path writes the operator profile for the first time. After that first write, the on-disk profile matches the full seed’s keys and values, except for keys that action intentionally changed. When code field defaults differ from the seed, the on-disk profile must not equal code field defaults alone.

### S3 — Load without a file stays in memory

The profile file is missing. The operator loads configuration without saving. Runtime uses the full seed in memory; that load does not create a profile file.

### S4 — Code field defaults fill gaps on an existing profile

An existing profile file is missing some keys. On ordinary load, missing keys are filled from **code field defaults** for runtime — not by re-merging from the seed. Gap-fill does not rewrite the on-disk file to equal code field defaults alone. The configuration companion note matches this gap-fill rule. First-write matching of seed keys and values is covered by S1 and S2.

### S5 — Seed keys stay aligned with the starting template

The keep-current check compares the full seed to the starting-template profile schema. Every expected key is present and no stale seed keys remain; otherwise the gate fails.

### S6 — Places stay out of the profile seed

The operator performs a first write of the profile from the full seed. Place catalog data is not carried in the seed or written into the profile; places remain only in the database.

### S7 — Report HTML does not create a profile file

The profile file is missing. The operator generates report HTML only. Report generation can complete while the profile file is still missing, and after report HTML only no operator profile file exists. A later explicit profile save is what creates or updates the file (and a first save follows S2).

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | No operator profile file exists | Operator runs init to create the profile | After first write, the on-disk profile matches the full seed’s keys and values (except that action’s intentional changes) |
| Failure that matters | No operator profile file exists; code field defaults differ from the full seed on at least one value | Operator runs init to create the profile | After first write, the on-disk profile is not equal to code field defaults alone |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Profile file is missing; an action other than init will persist the operator profile for the first time | That action writes the profile | After first write, the on-disk profile matches the full seed’s keys and values (except that action’s intentional changes) |
| Failure that matters | Profile file is missing; a prior in-memory load used the seed; learning or another path would treat missing as empty; code field defaults differ from the full seed on at least one value | That path performs the first persist | After first write, the on-disk profile is not equal to code field defaults alone |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Profile file is missing | Operator loads configuration without saving | After load without saving, runtime uses the full seed in memory |
| Failure that matters | Profile file is missing | Operator loads configuration without saving | After that load, no operator profile file exists |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | An existing profile file is missing some starting-template keys | Operator loads the profile | Missing keys are filled from code field defaults for runtime (not by re-merging from the seed) |
| Failure that matters | An existing profile file is missing some starting-template keys; code field defaults differ from the full seed on at least one value | Operator loads the profile | The on-disk profile is not rewritten to equal code field defaults alone; gap-fill applies in runtime only |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The full seed matches the starting-template profile schema (all expected keys present; no stale keys) | Keep-current seed-key check runs | The check passes |
| Failure that matters | The full seed is missing an expected starting-template key, or still contains a removed key | Keep-current seed-key check runs | The check fails |

### S6

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Operator uses the full seed as the starting profile | Inspects what the seed carries for places | Place catalog data is not stored in the seed; places remain database-owned |
| Failure that matters | Profile file is missing | Operator performs a first write of the profile (full seed) | The written profile has no place-catalog fields or place starting rows; places remain only in the database |

### S7

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Profile file is missing | Operator generates report HTML only | Report HTML generation completes while the profile file is still missing |
| Failure that matters | Profile file is missing | Operator generates report HTML only | After report HTML only, no operator profile file exists |
