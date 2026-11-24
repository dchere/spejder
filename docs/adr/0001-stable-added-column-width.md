# ADR-0001: Stable Added column width on Skills and Companies tables

Status: accepted

## Problem

On the Skills and Companies dashboard tables, the Added column can wrap or change width unpredictably as the table layout shares space. Operators need to read a date-like value (or an empty marker) on one row without the column stretching or collapsing while other columns absorb leftover space.

## Intent

Give Added a stable length enough to show its value on one row (date form or empty marker), without changing its header text, sort behavior, or cell value formatting unless required for width targeting, and without disturbing sticky headers, scroll panes, or existing checkbox and Action centering contracts.

## Decision

On the Skills and Companies dashboard tables, Added stays a stable one-line column sized for `YYYY-MM-DD` or the em dash when empty. Leftover horizontal space still goes to Skill (Skills) and Company (Companies). Added header text, sort behavior, and cell value formatting stay as they are. Sticky headers, scroll panes, and checkbox and Action centering stay as they are.

## Consequences

**Alternative that lost:** Leave Added as a normal flexible text column (or only widen the whole table / name column) and accept wrap or elastic width as viewport and content change.

**Why this wins:** A content-clear, single-line Added column sized for the known date shape stays readable and calm at common widths, without touching sort semantics, value formatting, or other column chrome contracts.

**What this locks / rules out:**

- Added must stay single-line and content-stable for the date form; it must not be the flexible leftover absorber.
- Skill / Company remain the primary leftover absorbers for those tables.
- No redesign of Added header wording, sort rules, or empty/date formatting for layout reasons alone.
- No change to sticky header / scroll-pane behavior, and no reopening of checkbox or Action centering contracts.
- Measuring or scripting column widths in the browser is out of scope when ordinary table presentation can meet the outcomes.

## Implementation Notes

Prefer presentation rules that keep Added from wrapping and that shrink-wrap it to a content-appropriate width (same family as other compact columns on those tables), sized for the date form. Companion notes that already document column chrome should record this contract; table presentation checks should cover single-line Added and stable width.

## Scenarios

### S1 — Skills table Added stays single-line and content-sized

An operator opens the Skills dashboard table and looks at the Added column for rows with a date and for rows with an empty marker.

### S2 — Companies table Added stays single-line and content-sized

An operator opens the Companies dashboard table and looks at the Added column for rows with a date and for rows with an empty marker.

### S3 — Leftover space and chrome contracts hold

An operator views Skills or Companies at a typical wide layout: name columns take leftover space; sticky headers and scroll panes still work; checkbox and Action centering look as before; Added header text and sort still behave as before.

## Behavior

### S1

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Skills table has leftover horizontal space and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views the Added column | Added header and each Added cell show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; Added does not receive leftover table width; Skill does |
| Failure that matters | Skills table has no leftover horizontal width to distribute (viewport squeezed) and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views Added beside Skill | Added header and each Added cell still show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; Added does not claim leftover table width |

### S2

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Companies table has leftover horizontal space and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views the Added column | Added header and each Added cell show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; Added does not receive leftover table width; Company does |
| Failure that matters | Companies table has no leftover horizontal width to distribute (viewport squeezed) and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views Added beside Company | Added header and each Added cell still show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; Added does not claim leftover table width |

### S3

| Case | Given | When | Then |
|------|-------|------|------|
| Success | Skills or Companies table has leftover horizontal space and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views the table chrome | Added header and each Added cell show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; on Skills, Skill gets leftover table width and Added does not; on Companies, Company gets leftover table width and Added does not; sticky header is present; scroll pane is present; checkbox-column headers and cells stay centered; Action header and cells stay centered; Added header text remains “Added”; Added stays sortable under the existing sort rules |
| Failure that matters | Skills or Companies table has no leftover horizontal width to distribute (viewport squeezed) and Added cells include both a `YYYY-MM-DD` value and an em dash | Operator views Added beside the name column | Added header and each Added cell still show the full value (`YYYY-MM-DD` or em dash) on one line with no wrapping; sticky header is present; scroll pane is present; checkbox-column headers and cells stay centered; Action header and cells stay centered; Added header text remains “Added”; Added stays sortable under the existing sort rules |
