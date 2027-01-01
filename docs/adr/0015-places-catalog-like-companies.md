# ADR-0015: Places catalog like Companies

Status: accepted

## Problem

Operators can durable-catalog companies (Promote with a small relevance bonus, Avoid that clears triage via viewed, merge/rename/aliases, and a company page of matching positions). Place is still only a free string on each position. There is no Places tab, no place Promote/Avoid, no alias merge for spellings, and no place page. Soft place preference and Skills-style Have/Want/Pass flags do not give the same operator control Companies already have. Work type already covers remote/onsite-style cases imperfectly; inventing a special Remote place row would fight that and invent catalog entries Spejder cannot reliably detect.

When a job’s stored place is `unknown`, leaving that job uncatalogued hides the miss. Leftover blank place is not `unknown`. Inventing a geography name for a blank place is still wrong. Treating `unknown` as a normal Promote/Avoid place would leak data as if it were a real place.

## Intent

Give Places the same product pattern as Companies: a separate Places tab, organic catalog rows from position place strings, Promote (including the same kind of small relevance bonus Companies get), Avoid that marks matching jobs viewed so they leave triage (not a score penalty), merge/rename/aliases, place pages, the same late-sync cleanup of unused (zero-membership) catalog rows, and the same Touched / user-override priority over auto flag changes. Do not soft-score place, do not use Skills-style flags, and do not predesign or force a Remote place.

Keep `unknown` as a catalog row for consistency, so jobs whose stored place is `unknown` have a catalog home. Blank place is not `unknown` and is not catalogued while it is still blank. Leftover blank is not frozen as a catalog rule: while place is still blank it stays uncatalogued; after a find-place attempt the stored place may become a real place or `unknown`. Promote and Avoid stay off on `unknown` because it is a data leak, not a real place. Do not invent other placeholder place names.

## Decision

1. **Places tab, Companies pattern.** The main dashboard gains a separate **Places** tab with the same kind of catalog chrome Companies already use: Promote, Avoid, Action (rename/delete), place name, Added, membership stats, Aliases; multi-select Merge and Delete; per-row rename/delete. Place pages mirror company pages (heading for that place’s positions, totals, expandable aliases when extras exist, rename/delete/back when catalogued). On the `unknown` row, Promote and Avoid stay off (Decision 2).

2. **Organic catalog from positions, plus `unknown`.** Catalog rows for real places are formed from non-blank place strings already on positions (same spirit as companies from job data). Spejder does not ship a predesigned place list of geography. Spejder does not invent placeholder geography names for a blank place. `unknown` is a catalog row for consistency: jobs whose stored place is `unknown` belong to that row. Jobs whose stored place is still blank do not belong to `unknown` and are not catalogued. `unknown` membership is only jobs whose stored place is `unknown`. Empty place after ingest, before stated and alias resolution finish, stays empty and is not `unknown` yet. Leftover blank is not a catalog keep-blank rule. `unknown` is a data leak, not a real place. Promote and Avoid stay off on `unknown`; the operator cannot turn Promote or Avoid on for `unknown`. Multi-city or odd strings start as one opaque display name plus aliases, the same way odd company strings do — no geo split, no forced city normalization in this part.

3. **Promote and Touched / user-override priority.** Real catalog places get a Promote flag with Touched, independent of Avoid. Promote includes the same kind of small relevance bonus Companies get for promoted membership (additive after skill terms; blank never promoted; `unknown` never promoted). Full Companies flag-priority parity on real places:
   - Manual checkbox sets Promote and marks Touched (and rescores). The operator’s Touched choice wins over every auto path.
   - Auto-Promote on Apply / Interview when untouched turns Promote on and leaves Touched off.
   - Unapply (and the same idle-clear paths Companies use) clears Promote only when untouched and idle; Touched Promote stays as the operator left it.
   - Stop does not silently auto-clear Promote. When Promote is on (Touched or untouched), Stopping a membership job asks whether to keep promoting (same Companies Stop ask). Keep promoting: Promote stays on and Touched is on. Not keeping promoting: Promote turns off and Touched is on. Soft place ± scoring is out.
   - Promote stays usable while Avoid is on: turning Promote on under Avoid marks Touched, leaves Avoid on, and still grants the promote bonus on next score/rescore.

   Promote on merge has full Companies Touched-merge parity:
   1. If any participant is Touched: survivor Promote is the OR of Promote **only among touched** participants; survivor Touched is on; untouched participants’ Promote bits do not contribute.
   2. If nobody is Touched: survivor Promote is the OR of all participants’ Promote bits; survivor Touched is on if and only if Promote disagreed across participants; when Promote agreed, Touched stays off.
   3. Avoid on merge stays the OR of all participants (Decision 4); this Promote rule does not invent a Touched rule for Avoid.

4. **Avoid.** Real catalog places get an Avoid flag independent of Promote (neither auto-clears the other; Promote stays usable while Avoid is on). Avoid is manual only — no auto path turns Avoid on or off. Avoid does not change scores and does not soft-hide. Turning Avoid on or off shows Yes / No / Cancel: Yes changes Avoid and bulk-views (on) or bulk-unviews safe non-pipeline viewed membership jobs (off) without clearing Promote/Touched; No flips only the flag; Cancel leaves flag and viewed unchanged. Pipeline membership (Applied / Interview / Stopped) stays viewed on Off+Yes. Future ingest / portal / upsert for an Avoid place marks viewed early so jobs leave triage (same Avoid early-view paths Companies use). Merge Avoid is the OR of participants. Skills-style Have/Want/Pass flags for place are out. Avoid stays off on `unknown`; the operator cannot turn Avoid on for `unknown`.

5. **Merge / rename / aliases / delete.** Operators can merge places into one canonical display, rename, and keep spellings as aliases that still resolve. On rename, the new display becomes the name, the old spelling remains an alias that still resolves, and membership jobs show the new display (when the new alias key is not owned by another place). Membership jobs rewrite to the survivor display on merge. Alias ownership conflicts refuse the rename/merge the same way Companies do (merge the other place too) rather than silently stealing identity. Delete (row or multi-select) removes the catalog row, its aliases, and membership jobs for that place (Companies-style cascade). A delete of an already-gone place id completes as soft already-gone (no hard failure): no catalog row is created for that id; other places remain unchanged.

6. **Unused / empty catalog cleanup.** Places get the same late-sync cleanup of unused catalog rows Companies get for unused companies: on the same sync cadence (after profile keyword learning on GUI sync and process-inbox), prune catalog places that have zero membership jobs; places that still have membership stay. Merge may scoped-prune empty losers the same way. Do not invent a softer keep rule or a different age-only retention for Places.

7. **Remote and work type boundary.** Work type already exists for remote/onsite-style cases and stays the home for that imperfect signal. Places must not replace work type and must not special-case Remote. Spejder must not invent or force a Remote catalog row. If a parsed place string is literally `Remote`, it may appear organically and the operator may Promote, Avoid, or Merge it like any other place. Parsing or detection of remote-as-place is unreliable and is not a Places duty in this part.

## Consequences

**Alternative that lost:** Soft place preference (±) only; or Skills-style Have/Want/Pass flags on place; or a place score penalty for Avoid; or folding place into Companies; or predesigning / forcing a Remote place row and treating Places as the home for remote/onsite; or keeping empty Places forever while Companies prune; or letting auto Promote override a Touched operator choice; or leaving jobs whose stored place is `unknown` uncatalogued; or treating leftover blank place as `unknown`; or cataloguing blank place; or treating `unknown` as a normal Promote/Avoid place; or inventing other placeholder geography names for a blank place.

**Why this wins:** Operators already know the Companies pattern. Reusing Promote bonus, Touched-over-auto priority, Avoid-via-viewed, merge/aliases, place pages, and the same unused empty-catalog prune gives durable control without a second scoring language or Skills chrome. Organic rows avoid a fake geography ontology. Leaving Remote unforced keeps work type’s job and avoids inventing rows Spejder cannot detect reliably. Cataloguing `unknown` keeps jobs whose stored place is `unknown` visible for consistency. Blank stays uncatalogued while it is still blank. Promote and Avoid off on `unknown` stop treating a data leak as a real place.

**What this locks / rules out:**

- Soft place ± scoring and Skills-style place flags are out of scope for this part.
- Avoid must not change relevance scores and must not soft-hide; early viewed (with Yes/No/Cancel bulk) is the contract; future ingest / portal / upsert auto-view when Avoid is on stays required even after bulk No; Avoid stays manual only.
- Promote and Avoid stay independent on real places (Promote usable under Avoid); merge Avoid = OR; merge Promote has full Companies Touched-merge parity (touched-only OR when any Touched; untouched OR with Touched on disagreement only).
- Touched / user override wins over auto for Promote (including Unapply idle-clear only when untouched; Stop asks keep/discard and does not silently auto-clear; keep and discard both leave Touched on).
- Delete cascades catalog row + aliases + membership jobs; already-gone delete is soft already-gone (no hard failure; no invented row).
- Unused Places with zero membership are pruned on the same late-sync cadence as unused Companies; Places with membership are kept; no softer keep-empty rule.
- Real catalog rows still form only from non-blank place strings other than `unknown`. Spejder does not invent placeholder geography names. No predesigned geography list; no forced Remote catalog entry.
- Blank place is not `unknown` and is not catalogued while it is still blank. Leftover blank is not a catalog keep-blank-forever rule. Empty place after ingest, before stated and alias resolution finish, stays empty and is not `unknown` yet.
- `unknown` is a catalog row for consistency. `unknown` membership is only jobs whose stored place is `unknown`. `unknown` is a data leak, not a real place.
- Promote and Avoid stay off on `unknown`. Turning Promote or Avoid on for `unknown` is out.
- Places must not replace or special-case work type for remote/onsite.
- Multi-city starts opaque (one name + aliases); geo-aware split is out of this part.
- Landing one-screen inventory names Places with one sentence alongside companies (ADR-0013 S1/S3); merge / Promote / Avoid rules stay out of the landing page (ADR-0013 S3 Failure that matters still holds).

## Scenarios

### S1 — Places tab from organic position places, plus `unknown`

An operator opens the main dashboard Places tab after positions carry place strings (including `unknown` jobs, still-blank place jobs, and odd multi-city strings). Real places catalog from non-blank place strings other than `unknown`. `unknown` is a catalog row for consistency. Blank place does not create a row and does not join `unknown`. Promote and Avoid stay off on `unknown`.

### S2 — Promote bonus, Touched, and auto-Promote

An operator Promotes a real catalog place (or applies / interviews / unapplies / Stops a membership job when Promote is untouched or Touched) and later scores or rescored membership jobs for that place; Touched / user override wins over auto; Stop asks whether to keep promoting. Promote stays off on `unknown`.

### S3 — Avoid clears triage without a score penalty

An operator toggles Avoid on a real catalog place, answers the bulk dialog, and later membership for that place arrives via ingest / portal / upsert; pipeline membership stays meaningful; Avoid stays manual only. Avoid stays off on `unknown`.

### S4 — Merge, rename, and aliases

An operator merges or renames places so spellings resolve to one canonical place; Promote Touched and Avoid OR rules apply on merge.

### S5 — Place page for membership positions

An operator opens a catalogued place page (or an uncatalogued place string that still has matching positions). Leftover blank place is not a place string and does not open as an `unknown` place page.

### S6 — Remote not forced; work type stays separate

Positions may be remote/onsite via work type, and some may carry a parsed place string `Remote`; the operator uses Places and work type without Spejder inventing an extra Remote row.

### S7 — Delete place

An operator deletes a catalogued place (row Action or multi-select), or confirms delete for a place id that is already gone.

### S8 — Unused place cleanup

Late sync runs the same unused/empty catalog prune Companies use; places with zero membership are removed and places with membership stay.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | At least one position has a non-blank place string that is not `unknown` and is not yet a distinct catalog display | Operator opens the Places tab | That place appears as a catalog row with the Companies-style columns (Promote, Avoid, Action, name, Added, stats, Aliases) |
| Success (`unknown`) | At least one position has place `unknown` | Operator opens the Places tab | The catalog shows the `unknown` row for those jobs; `unknown` is a catalog row for consistency, not a real place |
| Empty | At least one position has a blank place string; no position has place `unknown` | Operator opens the Places tab | Those blank-place positions do not create a catalog row and do not appear on an `unknown` row; Spejder does not invent placeholder geography names |
| Failure that matters | Positions exist whose place is `unknown`; Spejder has not been given a real place string for them | Operator opens the Places tab | Spejder does not invent placeholder geography names; those jobs appear on the `unknown` row; Promote and Avoid on `unknown` are off |
| Conflict | The `unknown` catalog row is listed | Operator tries to turn Promote or Avoid on for `unknown` | Promote stays off; Avoid stays off; `unknown` is not treated as a real Promote/Avoid place |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success (manual) | A real catalog place has Promote off, untouched | Operator turns Promote on | Promote on; Touched on; membership jobs get the same numeric promote bonus companies get on next score/rescore |
| Success (auto) | A real catalog place has Promote off, untouched | Membership job moves to Apply or Interview | Promote on; Touched stays off; membership jobs get that same bonus on next score/rescore |
| (Unapply idle clear) | A real catalog place has Promote on, untouched; the place is idle after Unapply (same idle meaning Companies use) | Operator Unapplies the last applied/interview membership that was keeping Promote | Promote turns off; Touched stays off |
| (Unapply Touched keeps) | A real catalog place has Promote on, Touched (operator set or kept Promote) | Operator Unapplies membership so the place would otherwise be idle | Promote stays on; Touched stays on |
| (Stop ask) | A real catalog place has Promote on (Touched or untouched) | Operator Stops a membership job for that place | Promote is not silently auto-cleared; the operator is asked whether to keep promoting (same Companies Stop ask) |
| (Stop keep) | A real catalog place has Promote on; Stop ask is showing | Operator chooses keep promoting | Promote stays on; Touched is on |
| (Stop discard) | A real catalog place has Promote on; Stop ask is showing | Operator chooses not to keep promoting | Promote turns off; Touched is on |
| (Promote under Avoid) | A real catalog place has Avoid on; Promote off | Operator turns Promote on | Promote is on; Touched is on; Avoid stays on; membership jobs get the same numeric promote bonus companies get on next score/rescore |
| Failure that matters | A real catalog place has Promote off and Touched (operator cleared it) | A membership job moves to Apply or Interview | Promote stays off; untouched auto-Promote does not turn it back on; no promote bonus applies for that place |
| Conflict (`unknown`) | The `unknown` catalog row exists; Promote on `unknown` is off | Operator turns Promote on for `unknown`, or a membership job on `unknown` moves to Apply or Interview | Promote on `unknown` stays off; no promote bonus applies for `unknown` |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A real catalog place has Avoid off; some membership jobs are unviewed and not pipeline | Operator turns Avoid on and chooses Yes | Avoid is on; those unviewed non-pipeline membership jobs become viewed and leave active triage; relevance scores are unchanged by Avoid |
| Failure that matters | A real catalog place has Avoid on; some membership jobs are Applied, Interview, or Stopped and viewed; some safe non-pipeline jobs are viewed | Operator turns Avoid off and chooses Yes | Avoid is off; safe non-pipeline viewed membership jobs become unviewed; Applied / Interview / Stopped stay viewed; Promote and Touched are unchanged |
| (No) | A real catalog place has Avoid off; some membership jobs are unviewed | Operator turns Avoid on and chooses No | Avoid is on; existing membership viewed bits are unchanged |
| (Cancel) | A real catalog place has Avoid off; membership viewed bits are mixed | Operator starts Avoid on and chooses Cancel | Avoid stays off; no membership viewed bits change |
| (No off) | A real catalog place has Avoid on; membership viewed bits are mixed | Operator turns Avoid off and chooses No | Avoid is off; existing membership viewed bits are unchanged; Promote and Touched are unchanged |
| (Cancel off) | A real catalog place has Avoid on; membership viewed bits are mixed | Operator starts Avoid off and chooses Cancel | Avoid stays on; no membership viewed bits change |
| (ingest) | A real catalog place has Avoid on | A new membership job for that place arrives via ingest / portal / upsert | That job is viewed early (leaves active triage); relevance score is unchanged by Avoid |
| (no auto Avoid) | A real catalog place has Avoid off | Membership job moves to Apply, Interview, Unapply, or Stop | Avoid stays off (Avoid remains manual only) |
| Conflict (`unknown`) | The `unknown` catalog row exists; Avoid on `unknown` is off; some `unknown` membership jobs are unviewed | Operator turns Avoid on for `unknown` | Avoid on `unknown` stays off; those membership jobs are not bulk-viewed by Avoid; `unknown` is not treated as a real Avoid place |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Two catalog places are selected; spellings differ; at least one has Avoid on and at least one has Avoid off; one is Touched with Promote off and another is untouched with Promote on | Operator merges them into one survivor display name | One survivor remains; loser aliases and membership resolve to the survivor; survivor Avoid is on (OR); survivor Promote is off and Touched is on |
| Success (rename) | A catalogued place has membership jobs; its current display is a resolvable spelling | Operator renames to a new display whose alias key is not owned by another place | Display becomes the new name; the old spelling remains an alias that still resolves; membership jobs show the new display |
| (Touched Promote-on) | One participant is Touched with Promote on; another is not Touched with Promote off | Operator merges them into one survivor | Survivor Promote is on; survivor Touched is on |
| (nobody-touched disagree) | No participant is Touched; at least one has Promote on and at least one has Promote off | Operator merges them into one survivor | Survivor Promote is on; survivor Touched is on |
| (nobody-touched agree off) | No participant is Touched; every participant has Promote off | Operator merges them into one survivor | Survivor Promote is off; survivor Touched is off |
| (nobody-touched agree on) | No participant is Touched; every participant has Promote on | Operator merges them into one survivor | Survivor Promote is on; survivor Touched is off |
| (Touched conflict) | Two participants are Touched (one Promote on, one Promote off); any others are not Touched | Operator merges them into one survivor | Survivor Promote is on; survivor Touched is on |
| (Avoid all off) | Every participant has Avoid off; Promote/Touched may differ under the Touched-merge rules | Operator merges them into one survivor | Survivor Avoid is off |
| Failure that matters | Operator renames or merges to a display whose alias key is owned by a different place not in the selection | Operator confirms rename or merge | The action is refused with a clear conflict; the other place’s identity is not stolen; membership and aliases of the source places are unchanged by that refused action |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A catalog place has aliases and membership positions | Operator opens that place’s page | The page lists positions for that place (alias-resolved), shows a place heading and total, and offers rename/delete/back when catalogued; expandable aliases appear when extras exist beyond the display |
| Failure that matters | Matching positions exist for a place string that is not catalogued | Operator opens that place’s page | Positions still list; rename/delete catalog chrome is absent; Back remains; Spejder does not auto-create a catalog row solely from opening the page |

### S6

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Some positions use work type for remote/onsite; no position place equals `Remote` | Operator opens Places | Places has zero rows whose display is `Remote`; every remote/onsite-style distinction still comes only from work type on the positions (work type fields unchanged; no Places-only remote flag) |
| Failure that matters | At least one position’s place string is `Remote` | Operator opens Places | The catalog contains exactly one row whose display matches that position’s place string (e.g. `Remote`); Spejder has not added any second Remote (or synonym) row that no position carried; work-type values on those positions are unchanged |

### S7

| Case | Given | When | Then |
|------|-------|------|------|
| Success | A catalogued place has membership jobs and aliases | Operator deletes that place (row or multi-select) | Catalog row and its aliases are gone; membership jobs for that place are removed with it (Companies-style cascade); Places no longer lists that place |
| Failure that matters | Operator deletes a place id that is already gone | Delete is confirmed / submitted | Delete completes as soft already-gone (no hard failure); no catalog row is created for that id; other places remain unchanged |

### S8

| Case | Given | When | Then |
|------|-------|------|------|
| Success | One catalog place has zero membership jobs; another catalog place still has at least one membership job | Late sync runs the unused/empty Places prune (same cadence as unused Companies) | The zero-membership place and its aliases are gone; the place with membership remains listed |
| Failure that matters | A catalog place still has membership jobs | Late sync runs the unused/empty Places prune | That place remains in the catalog; membership jobs are unchanged |
