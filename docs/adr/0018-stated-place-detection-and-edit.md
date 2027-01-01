# ADR-0018: Stated place detection and place-only edit

Status: accepted

## Problem

A position’s stored place is currently guessed from titles, after-dash crumbs, and nearby words. That invents cities, hubs, and shop names as if they were places, and it mis-associates a short place name that only appears inside a longer office list. Some sources never put place in the email (title-only mail; location only on the page). When guessing fails, the operator has no honest empty-or-unknown state and no place-only way to correct the stored place. Multi-office stated strings get split or normalized instead of kept as stated. After the operator adds a description on an Applied job, place is not retried on the same honest path.

Leftover blank place was left blank with no find-place attempt, while new empty place could later take a stated place from the page. Those two blanks must follow the same path. The skills loop currently runs for missing skills and can miss a job whose only gap is empty place.

## Intent

Remove guessing of the place. Work only with directly stated place, with the locked alias fallback when that path misses, and `unknown` plus place edit when both miss. If the email states place as a place, store it at ingest. If the email does not state place, leave it empty and later take stated place from the page. Empty place after ingest, before stated and alias resolution finish, stays empty and is not `unknown` yet. Leftover blank and new empty follow the same path. If that stated path misses, search whole catalog aliases in the full available data. If that also misses, put the job on `unknown` and let the operator edit the place. Multi-office stays one long stated string for the operator to merge and alias. After a manual description add on Applied, retry the same stated-then-alias path. Already stored wrong guessed places stay. Leftover blank is not frozen: it gets the same find-place attempt as new empty.

The skills loop runs when skills are missing or place is empty. Scope is unviewed, Applied, Interview, and Stopped. After page fetch, try place from all available data; store `unknown` only on miss. Rescore for sure. Skills rematerialize is optional. `unknown` is not a retry trigger.

## Decision

1. **Stated place at ingest.** If the email states place as a place, store that stated place at ingest. Dedicated email and source place fields count as stating place. Text after a dash is not always a place. Dash peel is not ingest-sure. Shop names, hub names, and Midt-splits after a dash are not a place at ingest.

2. **Empty at ingest when the email does not state place.** If the email does not state place, leave place empty at ingest. Do not guess from the title. Empty place after ingest, before stated and alias resolution finish, stays empty and is not `unknown` yet. Later, take stated place from the page when the page states it (including labels such as `Arbejdssted`, `Kontorlokation(er)`, and `Job Location`). Title-only mail with location only on the page follows this path. Leftover blank and new empty follow the same path.

3. **Alias fallback when the stated path misses.** If the stated path misses, search whole catalog aliases in the full available data, including page text. Search aliases, not display names. Prefer miss over mis-associate: a shorter alias must not match as a whole alias when it only sits inside a longer alias. When more than one alias appears, appearance priority is: promoted places first, then neither, then avoided last. When a catalog agreed display name is set, the stored place is that display name.

4. **Both miss: `unknown` and place edit.** If the stated path and the alias fallback both miss after resolution, add the job to `unknown` and allow the operator to edit the place. Blank stored place is not `unknown` until that find-place attempt misses. Shown place and stored place stay the same. Catalog agreed display name is used when set. Place edit is catalog select or type-in: while typing or editing, compare aliases and show names. Place edit is place-only; companies and title stay out of this part. If a stated or appearing town was never in the catalog, the operator sees it and can type it in.

5. **Multi-office stays one long stated string.** When the source states several offices as one string, store that long stated string. Do not split or normalize it here. The operator merges and aliases, and picks which place in the set is more important.

6. **Applied manual description retries the same path.** After the operator adds a manual description on an Applied job, retry the same stated-then-alias path (stated first, then alias fallback, then `unknown`). Initial parse still uses full available data, because manual description is only for Applied.

7. **Already stored wrong guessed places stay; leftover blank follows the empty path.** Rows already stored with a wrong guessed place stay as they are. Leftover blank is not left blank without a find-place attempt. Leftover blank and new empty follow the same stated-then-alias-then-`unknown` path. Blank place is not `unknown` until that attempt misses.

8. **Skills loop finds place when place is empty.** The skills loop runs when skills are missing or place is empty. Scope is unviewed, Applied, Interview, and Stopped. After page fetch, try place from all available data on that same stated-then-alias path. Store `unknown` only on miss. Rescore for sure after that pass. Skills rematerialize is optional. `unknown` is not a retry trigger: a job whose stored place is already `unknown` is not retried for place by this loop.

## Consequences

**Alternative that lost:** Keep guessing place from title, after-dash crumbs, and nearby words; treat after-dash as ingest-sure; require place in the email even when the source only states it on the page; treat empty place after ingest as `unknown` before stated and alias resolution finish; leave leftover blank blank with no find-place attempt; treat leftover blank differently from new empty; run the skills loop only for missing skills and skip empty place; skip unviewed, Applied, Interview, or Stopped jobs that have empty place; store `unknown` before trying place from all available data after page fetch; skip rescore after that pass; require skills rematerialize; retry place when stored place is already `unknown`; search display names instead of aliases; let a shorter alias match inside a longer office-list alias; pick any appearing alias without promoted-then-neither-then-avoided priority; invent a real place when both paths miss; leave no place edit, or fold companies and title into that edit; split multi-office strings at store time; skip retry after an Applied manual description; rewrite already stored wrong guessed places as part of this change.

**Why this wins:** Directly stated place is what the source actually said. Empty at ingest plus later page labels covers title-only mail without inventing a city from the title. Leftover blank and new empty on the same path stop leaving old blanks without a find-place attempt. The skills loop trigger of missing skills or empty place, in the locked scope, finds place after page fetch from all available data and stores `unknown` only on miss. Rescore after that pass keeps ranking honest. Optional rematerialize avoids forcing a skills rewrite when place was the only gap. Not retrying `unknown` keeps a finished miss from looping. Whole-alias search, miss over mis-associate, and the locked appearance priority recover a merged spelling without attaching the wrong catalog row. `unknown` plus place-only edit gives the operator a honest miss. Keeping the long multi-office string leaves merge and which-place-matters with the operator. Retry after Applied description uses the same path. Leaving already stored wrong guessed places avoids a silent rewrite of history.

**What this locks / rules out:**

- Guessing place from title, after-dash crumbs, or nearby words is out. Only directly stated place, then the locked alias fallback, then `unknown`.
- Dedicated email and source place fields count as stating place at ingest. Dash peel is not ingest-sure. After-dash shop names, hub names, and Midt-splits are not a place at ingest.
- When the email does not state place, ingest leaves place empty. Empty place after ingest, before stated and alias resolution finish, stays empty and is not `unknown` yet. Stated place may be taken later from the page, including `Arbejdssted`, `Kontorlokation(er)`, and `Job Location`. Title-only mail with location only on the page is in this path.
- Leftover blank and new empty follow the same path. Leaving leftover blank blank with no find-place attempt is out.
- Already stored wrong guessed places stay. Blank place is not `unknown` until the find-place attempt misses.
- Alias fallback searches whole catalog aliases in the full available data, including page text. Display-name search is out. A shorter alias must not match inside a longer alias. Miss is preferred over mis-associate.
- Appearance priority is promoted first, then neither, then avoided last.
- When both paths miss after resolution, the job is on `unknown` and the operator may edit place. Shown place and stored place stay the same. Catalog agreed display name is used when set.
- Place edit is catalog select or type-in, comparing aliases and showing names when typing or editing. Place-only; companies and title stay out of this part.
- Multi-office is stored as one long stated string. Split or forced city normalization at store time is out. The operator merges and aliases, picking which place in the set is more important.
- After a manual description add on Applied, the same stated-then-alias path is retried. Initial parse still uses full available data.
- The skills loop runs when skills are missing or place is empty. Scope is unviewed, Applied, Interview, and Stopped. After page fetch, try place from all available data; `unknown` only on miss. Rescore for sure. Skills rematerialize is optional. `unknown` is not a retry trigger.

## Scenarios

### S1 — Email states place as a place

An email states place as a place, including via a dedicated email or source place field. Ingest stores that stated place. After-dash text is not treated as a stated place unless the email states place as a place.

### S2 — Email silent; page may state place later

The email does not state place (including title-only mail whose location is only on the page). Ingest leaves place empty. Empty stays empty, and is not `unknown` yet, until stated and alias resolution finish. Later, if the page states place, that stated place is taken from the page. Leftover blank follows this same empty path.

### S3 — Stated path misses; whole-alias fallback

The stated path misses. Spejder searches whole catalog aliases in the full available data, including page text. Search uses aliases, not display names. Prefer miss over mis-associate. Appearance priority: promoted first, then neither, then avoided last.

### S4 — Both miss; job on `unknown`; operator edits place

Stated path and alias fallback both miss after resolution. The job is on `unknown`. The operator edits place by catalog select or type-in, comparing aliases and showing names. Place-only. Shown place and stored place stay the same.

### S5 — Multi-office stored as one long stated string

The source states several offices as one string. That long stated string is stored. The operator merges and aliases, picking which place in the set is more important.

### S6 — Already stored wrong guessed places stay

A position was already stored with a wrong guessed place before this rule is in force. That stored place stays as it was. A leftover blank place is not treated as that frozen wrong guess.

### S7 — Applied manual description retries stated-then-alias

An Applied job gets a manual description. Spejder retries the same stated-then-alias path. Initial parse of other jobs still uses full available data, because manual description is only for Applied.

### S8 — Skills loop finds place for empty place

A job in scope (unviewed, Applied, Interview, or Stopped) has missing skills or empty place. The skills loop runs. After page fetch, place is tried from all available data. `unknown` is stored only on miss. The job is rescored. Skills rematerialize may run or may be skipped.

### S9 — `unknown` is not a retry trigger

A job already stored as `unknown` is in the skills-loop scope. The loop does not retry place for that job.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The email states place as a place, including a dedicated email or source place field | The position is ingested | Stored place is that stated place |
| Failure that matters | The email has after-dash text that is a shop name, a hub name, or a Midt-split, and the email does not otherwise state place as a place | The position is ingested | Stored place is empty, not that after-dash shop name, hub name, or Midt-split |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The email does not state place | The position is ingested | Place is left empty |
| Success (page) | The email did not state place; ingest left place empty; the page states place (including `Arbejdssted`, `Kontorlokation(er)`, or `Job Location`) | Later place resolution runs on the page | Stored place is that stated place from the page |
| Failure that matters | The email does not state place; the title or after-dash text looks like it might name a place | The position is ingested | Place stays empty; place is not guessed from the title or from after-dash text |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The stated path missed; catalog place agreed display name is `Aarhus`; `Tilst` is an alias of that place and is not itself the display name; the full available data, including page text, contains `Tilst` and does not contain `Aarhus` | Alias fallback runs | Stored place is `Aarhus`; shown place is `Aarhus` |
| Failure that matters | The stated path missed; `Copenhagen` is a catalog alias; available data contains `Copenhagen, Aarhus, Aalborg`; that longer string is not a catalog alias; no other whole catalog alias appears | Alias fallback runs | Stored place is `unknown`, not `Copenhagen` |
| Conflict | The stated path missed; aliases of a promoted place and of a neither place, or of an avoided place, both appear as whole aliases | Alias fallback runs | Stored place is the promoted place’s catalog agreed display name |
| Conflict | The stated path missed; no promoted-place alias appears; aliases of a neither place and of an avoided place both appear as whole aliases | Alias fallback runs | Stored place is the neither place’s catalog agreed display name |
| Empty | The stated path missed; the only whole catalog alias that appears is an alias of an avoided place | Alias fallback runs | Stored place is that avoided place’s catalog agreed display name |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The stated path missed and the alias fallback missed after resolution | Place resolution finishes | The job’s stored place is `unknown`; shown place is `unknown` |
| Success (edit) | The job is on `unknown`; the operator edits place by catalog select or by typing, while aliases are compared and names are shown | The operator confirms the place | Stored place is the chosen place; shown place matches stored place; when a catalog agreed display name is set, shown and stored use that name |
| Failure that matters | The job is on `unknown`; a town such as `Tilst` appears in the available data and was never in the catalog | The operator opens place edit and types that town | Stored place is the typed place; shown place matches stored place; companies and title are not part of this edit |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The source states several offices as one long string | Place is stored | Stored place is that long stated string |

### S6

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A position was already stored with a wrong guessed place before this rule is in force | This rule is in force | That already stored wrong guessed place stays as it was |
| Failure that matters | A position was already stored with a blank place before this rule is in force; the job is in skills-loop scope; all available data can yield a place | The skills loop runs | After page fetch, stored place is that found place; stored place is not blank |

### S7

| Case | Given | When | Then |
|------|-------|------|------|
| Success | The job is Applied; the operator adds a manual description; that description or other full available data states place as a place | Retry runs | Stored place is that stated place |
| Success (alias) | The job is Applied; the operator adds a manual description; the stated path misses; a whole catalog alias hits in the full available data, including the added description | Retry runs | Stored place is that alias’s catalog agreed display name |
| Failure that matters | The job is Applied; the operator adds a manual description; stated path and alias fallback still miss | Retry runs | Stored place is `unknown` |
| Conflict | Initial parse of a position that is not an Applied manual-description add; the email or page states place as a place | Initial place parse | Stored place is that stated place from the full available data |

### S8

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A job is unviewed, Applied, Interview, or Stopped; place is empty (leftover blank or new empty); the page states place | The skills loop runs, including when skills are already present | After page fetch, stored place is that stated place from all available data; the job is rescored |
| Success (alias) | A job is unviewed, Applied, Interview, or Stopped; place is empty (leftover blank or new empty); the stated path misses; a whole catalog alias hits in all available data after page fetch | The skills loop runs | Stored place is that alias’s catalog agreed display name; the job is rescored |
| Failure that matters | A job is unviewed, Applied, Interview, or Stopped; place is empty; after page fetch, stated place and alias fallback both miss | The skills loop runs | Stored place is `unknown`; the job is rescored |

### S9

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A job in skills-loop scope already has stored place `unknown`; available data now contains a stated place or a whole catalog alias | The skills loop runs | Stored place stays `unknown`; place is not retried; `unknown` is not a retry trigger |
