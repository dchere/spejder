# ADR-0014: Position skill generation quality and post-extract remap

Status: accepted

## Problem

Position skill extract still emits near-duplicate analogues of existing good skills and residual weak or mistaken phrases. Soft prefer-known in the extract prompt is not enough. Matching known skills by exact key alone leaves near-forms as new skills.

## Intent

Keep current-scale known vocabulary in the extract prompt and keep current gates for already-matched known skills (including must-appear-in-job-text style acceptance on that path). Do not strip the catalog from the prompt for this part. After raw extract, add an additive post-extract mapper that quality-gates candidates before Merge, deterministically merges near-forms onto an existing good catalog or already-extracted form when confident, applies blocked / malformed / toxicity (bad cloud) only to names that did not merge, and only then accepts truly new skills. Merge is deterministic only — no model remap. When Merge is not confident, keep as new (later phrasing or cloud may still drop). Hard refuse false merges: a longer multi-token name with an extra content token must not collapse onto the shorter name; distinct prefix or stem pairs must stay distinct; hypernyms must not collapse unless an explicit alias says otherwise.

## Decision

1. **Keep catalog in the extract prompt.** Current-scale known vocabulary stays in the extract prompt. Soft prefer-known remains. This part does not remove the catalog from the prompt (blind or partial).

2. **Keep current gates for already-matched known skills.** When a known skill is already matched on the existing known path, keep today’s acceptance gates for that path, including must-appear-in-job-text style checks. Exact-key known acceptance is unchanged by this ADR except that near-forms that never hit exact key go through the post-extract mapper below.

3. **Additive post-extract mapper after raw extract.** After raw extract, run a mapper in this order:
   1. The candidate must pass phrase-quality / inadequate checks before Merge is attempted.
   2. Deterministic Merge of near-forms onto an existing good catalog form or an already-extracted good form in the same job, when the rule is confident.
   3. Blocked / malformed / toxicity (bad cloud) apply only to names that did **not** merge.
   4. Only then accept truly new skills.

4. **Merge ownership is deterministic only.** No model-as-judge remap. No model merge step.

5. **Unconfident Merge keeps as new.** When Merge is not confident, the name stays as a candidate new skill; later phrasing or cloud filters may still drop it. Forced merge is refused.

6. **Hard refuse false merges.** Do not collapse:
   - a longer multi-token name that adds an extra content token onto the shorter name (distinct skills stay distinct);
   - distinct prefix or stem pairs that are different skills;
   - a hypernym onto a broader label unless an explicit alias says otherwise.

7. **Same product path.** Skill generation still goes generate → normalize → filter → cache. This ADR does not add a second product path.

## Consequences

**Alternative that lost:** Blind extract (strip catalog from the prompt). Or LLM-as-judge Merge. Or Merge-before-quality (attach first, quality later). Or Drop-before-Merge-only (drop weak phrases but never remap near-forms onto good existing forms). Or relying on soft prefer-known / exact-key match alone.

**Why this wins (Hybrid + Keep + deterministic Merge):** Keeping the catalog in the prompt preserves today’s known-skill hit rate and known-path gates. An additive post-extract mapper fixes near-duplicates that exact-key match misses, without trusting a model to invent merges. Quality before Merge stops weak phrases from attaching to the catalog. Blocked / malformed / toxicity stay on the non-merged path so a successful Merge onto a good form is not undone by those filters. Unconfident near-forms stay as new rather than forced merges. Hard false-merge refusals keep distinct skills distinct.

**What this locks / rules out:**

- Catalog stays in the extract prompt at current scale for this part; Blind extract and Partial removal of catalog from the prompt are out of scope.
- Already-matched known skills keep current gates, including must-appear-in-job-text style acceptance on that path.
- Post-extract order is fixed: quality / inadequate → deterministic Merge when confident → blocked / malformed / toxicity only for non-merged names → accept truly new.
- Merge is deterministic only; model remap is ruled out.
- Unconfident Merge does not force a target; the name stays as new subject to remaining filters.
- False-merge class is refused (extra content token; distinct prefix/stem; hypernym without explicit alias).
- No second product path outside generate → normalize → filter → cache.
- Out of scope for this ADR: popular skills absent from the job text or present-but-not-required evidence tightening; adaptive vocab budget / changing prompt known-list size by context window; model remap; Blind or Partial catalog removal from the extract prompt.

## Scenarios

### S1 — Confident near-form remaps to the existing good form

Raw extract emits a near-form of a catalog skill or of a good skill already extracted for the same job. The candidate passes phrase-quality / inadequate checks. The deterministic Merge rule is confident. The mapper remaps onto that existing good form. The near-form is not kept as a new skill. After a successful Merge, blocked / malformed / toxicity do not apply to that merged name.

### S2 — Weak or inadequate phrase is dropped

Raw extract emits a weak or inadequate phrase. Phrase-quality / inadequate checks fail. The name is dropped. It does not become a new skill and does not attach to the catalog or to another extracted skill via Merge.

### S3 — Truly novel skill with no confident merge target is kept as new

Raw extract emits a skill that is truly new: no confident Merge target in the catalog or among already-extracted good forms for the same job. The candidate passed phrase-quality so Merge was considered and declined for lack of confidence. Remaining blocked / malformed / toxicity filters for non-merged names still apply. When those pass, the skill is accepted as new.

### S4 — False merge refused; unconfident near-form stays as new

Distinct skills that would be a false merge stay distinct (longer multi-token with an extra content token; distinct prefix or stem pairs; hypernym without an explicit alias). When a near-form has no confident Merge target, Merge does not replace it with the existing catalog or same-job form; that existing form’s membership is unchanged by Merge for that candidate.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Raw extract emitted a near-form of a catalog skill or of a good skill already extracted for the same job; the candidate passes phrase-quality / inadequate checks; the deterministic Merge rule is confident | Post-extract mapper runs | The skill ends as that existing good form; the near-form is not kept as a new skill |
| Failure that matters | The same candidate has already been remapped by confident Merge onto an existing good form | Blocked / malformed / toxicity (bad cloud) filters run | Those filters do not drop or rewrite the merged skill; blocked / malformed / toxicity apply only to names that did not merge |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Raw extract emitted a weak or inadequate phrase that fails phrase-quality / inadequate checks | Post-extract mapper runs | The phrase is absent from the job’s accepted skills; it is not present as a new skill and is not present as any catalog or same-job skill form |
| Failure that matters | The same weak or inadequate phrase would have had a plausible catalog or same-job near-form target if Merge ran first | Post-extract mapper runs | The phrase is absent from the job’s accepted skills; no catalog or same-job skill form is added or substituted for it |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Raw extract emitted a skill with no confident Merge target in the catalog or among already-extracted good forms for the same job; phrase-quality passed; blocked / malformed / toxicity for non-merged names also pass | Post-extract mapper runs | The skill is accepted as a new skill |
| Failure that matters | Raw extract emitted a skill with no confident Merge target; phrase-quality passed; the name fails blocked / malformed / toxicity on the non-merged path | Post-extract mapper runs | The skill is not accepted as new |

### S4

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Raw extract emitted a name in the false-merge class relative to a catalog or same-job form (longer multi-token with an extra content token; distinct prefix or stem pair; or hypernym with no explicit alias) | Post-extract mapper runs | The names stay distinct; Merge does not collapse them |
| Failure that matters | Raw extract emitted a near-form of a catalog or same-job skill; phrase-quality passed; the deterministic Merge rule is not confident | Post-extract mapper runs | Merge does not replace the near-form with the existing catalog or same-job form; the existing form’s membership is unchanged by Merge for that candidate |
| (conflict / alias) | Raw extract emitted a hypernym-style near-form and an explicit alias says the merge is allowed; phrase-quality passed | Post-extract mapper runs | Deterministic Merge maps the name onto the aliased target; the hard hypernym refuse does not apply when that explicit alias allows the merge |
