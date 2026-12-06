# ADR-0002: Company merge Promote respects Touched

Status: accepted

## Problem

When companies are merged, Promote was combined with a plain OR across every participant. An untouched company that still carried auto-Promote could turn Promote back on for the survivor even when the operator had already cleared Promote on a touched company. The manual clear was lost.

## Intent

On merge, a manual Promote decision (Touched) must control the survivor’s Promote bit. Untouched auto-Promote must not override that decision. When nobody has touched Promote, disagreement across participants must still surface as Touched so the merge is visible as a Promote choice. Avoid merge stays an OR of all participants.

## Decision

When merging company flags:

1. If any participant has Promote Touched: survivor Promote is the OR of Promote **only among touched** participants; survivor Touched is True. Untouched participants’ Promote bits do not contribute to survivor Promote.
2. If no participant is touched: survivor Promote is the OR of all participants’ Promote bits; survivor Touched is True if and only if Promote disagreed across participants.
3. Avoid remains the OR of all participants’ Avoid bits (unchanged).

## Consequences

**Alternative that lost:** Keep survivor Promote as the OR of Promote across all participants (touched and untouched), and set Touched if any participant was touched or Promote disagreed.

**Why this wins:** A cleared, touched Promote stays off when merged with untouched auto-Promote companies. Manual Promote-on still stays on when merged with untouched Promote-off. Untouched-only merges still OR Promote and mark Touched on disagreement so the operator sees that the merge chose a Promote value. Avoid merge behavior does not change.

**What this locks / rules out:**

- Untouched Promote must never flip survivor Promote when any participant is Touched.
- When any participant is Touched, survivor Touched is always True after the merge.
- When nobody is Touched, Promote disagreement must set Touched; Promote agreement must leave Touched False.
- Avoid must stay OR-of-all; this ADR does not invent a Touched rule for Avoid.
- Reverting to OR-all Promote (including untouched bits whenever anyone is Touched) is out of scope.

## Scenarios

### S1 — Manual Promote-off survives untouched Promote-on

An operator merges a company they cleared Promote on (Touched, Promote off) with a company that still has auto-Promote (Promote on, not Touched).

### S2 — Manual Promote-on survives untouched Promote-off

An operator merges a company they set Promote on (Touched, Promote on) with a company that has Promote off and is not Touched.

### S3 — Untouched Promote: disagree marks Touched; agree leaves Touched off

An operator merges companies where nobody has Touched Promote. Promote may disagree across participants or agree on or off.

### S4 — Avoid still ORs across every participant

An operator merges companies where Avoid differs across participants; Promote/Touched rules from this ADR may also apply in the same merge.

### S5 — Touched Promote conflict ORs among touched

An operator merges two or more companies that are Touched with disagreeing Promote values (and may include other untouched participants).

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | One participant is Touched with Promote off; another is not Touched with Promote on | Operator merges those companies into one survivor | Survivor Promote is off; survivor Touched is on |
| Failure that matters | One participant is Touched with Promote off; two or more other participants are not Touched with Promote on | Operator merges all of them into one survivor | Survivor Promote is off; survivor Touched is on |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | One participant is Touched with Promote on; another is not Touched with Promote off | Operator merges those companies into one survivor | Survivor Promote is on; survivor Touched is on |
| Failure that matters | One participant is Touched with Promote on; two or more other participants are not Touched with Promote off | Operator merges all of them into one survivor | Survivor Promote is on; survivor Touched is on |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | No participant is Touched; at least one has Promote on and at least one has Promote off | Operator merges those companies into one survivor | Survivor Promote is on; survivor Touched is on |
| Failure that matters | No participant is Touched; every participant has Promote off | Operator merges those companies into one survivor | Survivor Promote is off; survivor Touched is off |
| (empty / agreement) | No participant is Touched; every participant has Promote on | Operator merges those companies into one survivor | Survivor Promote is on; survivor Touched is off |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | At least one participant has Avoid on and at least one has Avoid off | Operator merges those companies into one survivor | Survivor Avoid is on |
| Failure that matters | Every participant has Avoid off; one is Touched with Promote off and another is not Touched with Promote on | Operator merges them into one survivor | Survivor Avoid is off |

### S5

| Case | Given | When | Then |
|------|-------|------|------|
| Conflict | Two participants are Touched (one Promote on, one Promote off); any others are not Touched | Operator merges them into one survivor | Survivor Promote is on; survivor Touched is on |
