# ADR-0019: Position merge by title, company, and Places catalog identity

Status: accepted

## Problem

Two stored positions can be the same opening under different links. Merge today can treat title and company as enough, so rows with different places, or with no honest place yet, collapse. After place is found, leftover duplicates can remain because merge does not run again.

## Intent

Merge positions only when title, company, and Places catalog identity all match. Skip merge when place is empty or `unknown`. Run merge again after the skills and place pass, so rows that gained a real catalog place can then merge.

## Decision

1. **Identity is title, company, and Places catalog identity.** Two positions merge only when title, company, and Places catalog identity match. Places catalog identity is the catalogued place those stored place strings resolve to, including aliases of the same catalog place.

2. **Skip empty or `unknown`.** If either position’s stored place is empty or `unknown`, do not merge those positions.

3. **Run again after the skills and place pass.** After the skills loop has tried place for empty place, run position merge again so newly filled catalog places can merge.

## Consequences

**Alternative that lost:** Merge on title and company only; merge when place is empty or `unknown`; treat two different catalog places as the same position; skip the second merge after the skills and place pass.

**Why this wins:** Title, company, and Places catalog identity keep two offices of the same role distinct until they share a catalog place. Skipping empty and `unknown` avoids merging rows that do not yet have a real place. Running merge again after place is found catches duplicates that were skipped while place was still empty.

**What this locks / rules out:**

- Position merge identity is title, company, and Places catalog identity. Title-and-company-only merge is out.
- Empty place and `unknown` are skipped; those rows are not merged.
- Position merge runs again after the skills and place pass.
- Different Places catalog identities do not merge, even when title and company match.

## Scenarios

### S1 — Matching title, company, and catalog place merge

Two positions have the same title, the same company, and the same Places catalog identity. Position merge runs. One position remains.

### S2 — Empty or `unknown` place is skipped

Two positions have the same title and company. At least one has empty place or `unknown`. Position merge runs. Those positions are not merged.

### S3 — Merge runs again after the skills and place pass

Two positions started with empty place, so the first merge skipped them. The skills and place pass then stores the same catalog place on both. Position merge runs again. They merge.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Two positions have the same title, the same company, and the same Places catalog identity | Position merge runs | One position remains for that title, company, and catalog place |
| Failure that matters | Two positions have the same title and the same company, but different Places catalog identities | Position merge runs | Both positions remain; they are not merged |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Failure that matters | Two positions have the same title and the same company; at least one stored place is empty or `unknown` | Position merge runs | Those positions are not merged |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Two positions had empty place and were skipped by merge; the skills and place pass then stored the same Places catalog identity on both | Position merge runs again after that pass | One position remains for that title, company, and catalog place |
