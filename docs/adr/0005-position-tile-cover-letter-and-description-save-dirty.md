# ADR-0005: Position-tile cover letter and manual description Save follow dirty/empty rules

Status: accepted

Does not reopen or supersede ADR-0003. Portrait, Reflection, and voice card Save rules stay as ADR-0003 states them. This record covers only Save enable/disable on position tiles for cover letter and manual description.

## Problem

On a position tile, Save for cover letter and for manual description can stay clickable when the field is empty or still matches the last saved or loaded value. That differs from Portrait, Reflection, and voice Save (ADR-0003), where Save is disabled unless the text is non-empty and dirty, so the user cannot tell when a position-tile field needs saving and can trigger a no-op Save.

## Intent

Position-tile cover letter Save and manual description Save match the dirty/empty enable rules the user already knows from Portrait / Voice / Reflection: Save is only available when the field has non-empty text that differs from the last saved or loaded baseline; after a successful Save, the baseline updates and Save turns off until the next real edit.

## Decision

1. **Scope.** Only the cover-letter field and the manual-description field on a position tile. Other controls and other cards are out of scope. ADR-0003 chrome is unchanged.
2. **Same rule for both fields.** Cover letter and manual description each apply the same Save enable/disable contract independently.
3. **Save disabled when empty.** If the field’s textarea is empty, that field’s Save is disabled.
4. **Save disabled when not dirty.** If the textarea text equals the last saved or loaded baseline for that field, Save is disabled (unchanged / not dirty).
5. **Save enabled only when non-empty and dirty.** Save is enabled only when the textarea is non-empty and its text differs from that field’s baseline.
6. **Baseline after successful Save.** After a successful Save for that field, the baseline becomes the saved text and Save is disabled until the user changes the text again to a non-empty value that differs from the new baseline.

## Consequences

**Alternative that lost:** Leave position-tile cover letter and manual description Save always enabled (or enabled whenever non-empty only), and treat ADR-0003’s dirty/empty Save rules as applying only to Portrait / Voice / Reflection cards.

**Why this wins:** One consistent Save affordance: empty or unchanged means disabled; non-empty and dirty means enabled; successful Save resets the baseline. The user already relies on that pattern on bootstrap cards; position tiles stop inviting no-op Saves and stop looking “dirty” when they are not.

**What this locks / rules out:**

- Cover letter Save and manual description Save on position tiles only; no change to Portrait, Reflection, or voice Save behavior from ADR-0003.
- Save disabled when empty; Save disabled when text equals last saved/loaded baseline; Save enabled only when non-empty and dirty.
- After successful Save, baseline updates for that field and Save disables until a later non-empty dirty edit.
- Does not redefine Update, Generate, Copy, letter writing, or other position-tile actions beyond these two Saves’ enable/disable and post-save baseline.

## Scenarios

### S1 — Cover letter Save on a position tile

The user edits the cover letter on a position tile and uses that field’s Save. Save follows empty / dirty / post-save baseline rules for cover letter only.

### S2 — Manual description Save on a position tile

The user edits the manual description on a position tile and uses that field’s Save. Save follows the same empty / dirty / post-save baseline rules for manual description only; cover letter Save state is independent.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Cover letter textarea is non-empty and differs from the last saved or loaded cover-letter baseline | User views cover letter Save, then successfully Saves | Cover letter Save is enabled before persist; after successful Save, the cover-letter baseline equals the saved text and cover letter Save is disabled |
| Failure that matters | Cover letter textarea is empty, or equals the last saved or loaded cover-letter baseline (including immediately after a successful Save with no further edit) | User views cover letter Save | Cover letter Save is disabled |
| Second try | After a successful cover letter Save, the user changes the cover letter to a different non-empty value | User views cover letter Save | Cover letter Save is enabled |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Manual description textarea is non-empty and differs from the last saved or loaded manual-description baseline | User views manual description Save, then successfully Saves | Manual description Save is enabled before persist; after successful Save, the manual-description baseline equals the saved text and manual description Save is disabled |
| Failure that matters | Manual description textarea is empty, or equals the last saved or loaded manual-description baseline (including immediately after a successful Save with no further edit) | User views manual description Save | Manual description Save is disabled |
| Second try | After a successful manual description Save, the user changes the manual description to a different non-empty value | User views manual description Save | Manual description Save is enabled |
| Conflict | Cover letter is dirty (non-empty and differs from its baseline); manual description equals its baseline | User views Save on each field | Cover letter Save is enabled; manual description Save is disabled |
