"""ADR-0013 use-case tests: operator landing page vs maintainer notes.

One test per accepted matrix row. Production is the package README (and existing
CLI / dashboard notes). No production code is imported for classification —
helpers in this module are the scenario predicates.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

from spejder.tests.test_adr0012_site_brand_mark_favicon_report_heading_readme import (
    PACKAGE_README,
    _readme_text,
    composed_readme_header_issues,
    opening_pitch,
)

CLI_NOTES = PACKAGE_README.parent / "cli.md"
DASHBOARD_NOTES = PACKAGE_README.parent / "workflows" / "dashboard.md"

REMAINING_FLAGS = ("--max-input-chars", "--quiet-model")

# Dump README without the operator product-story set (S1 Failure fixture).
_S1_FAILURE_DUMP_README = """# spejder

## Table of contents
- [Notes](#notes)

## Project layout
**Layout A — project folder with a `spejder` subdirectory**
**Layout B — clone used as the project folder**

## CLI commands
Options: `--max-input-chars`, `--quiet-model`.

## Dashboard
**Badges:** soft-hidden cards use the split form `n + k/N` (**k** in darker grey);
otherwise `(n+k)/N`.

## Notes
- Sync / `process-inbox` skip skill materialize for viewed non-pipeline jobs.
"""

# Story present plus maintainer dump that must not return to the landing page (S3 Failure).
_S3_FAILURE_STORY_PLUS_DUMP = """# spejder

<img src="static/brand-illustration.png" alt="spejder" width="160" />

Local CLI for parsing job emails, scoring relevance from a profile, and triaging in a browser.

## Writing
Posts about Spejder: none yet.

## Quick start
Python 3.10+, virtual environment, `pip install -r requirements.txt`.
`python3 -m spejder.cli init-profile --path ./profile.json`
Drop job mail in the inbox, `process-inbox`, `serve-gui`, open http://127.0.0.1:8765/report.html.
Remaining commands: [CLI notes](cli.md). Dashboard internals: [dashboard notes](workflows/dashboard.md).

## Dashboard
Tabs and toolbar. One sentence: triage is Relevant / Not relevant.
One sentence: apply is Applied / Interview / Stopped.
One sentence: skills is the Skills tab.
One sentence: companies is the Companies tab.
One sentence: places is the Places tab.

Options: `--max-input-chars`, `--quiet-model`.
Profile LIMIT `L` caps non-hidden R/NR cards (list-size internals).
Multi-select Merge (≥2; one modal with a display-name field).
**Promote** drives the applied-company relevance bonus (user-touched).
**Avoid** toggle shows Yes / No / Cancel.

## Your files
profile.json, jobs.db, inbox/, outbox/
"""

_S2_EMPTY_ROUTE_README = """# spejder

<img src="static/brand-illustration.png" alt="spejder" width="120" />

Local CLI for parsing job emails, scoring from a profile, triaging in a browser.

## Quick start
Python 3.10, virtualenv, pip install, init-profile, inbox, process-inbox, serve-gui,
http://127.0.0.1:8765/report.html.
"""

# Remaining commands belong in CLI notes — not inlined onto a no-route landing page.
_S2_EMPTY_CLI_NOTES_DESTINATION = CLI_NOTES.name
_S2_EMPTY_CLI_NOTES = """
Remaining commands and flags (not the landing-page repair):
`--max-input-chars`, `--quiet-model`.
"""

_S4_EMPTY_NO_FEATURES_NO_OUTCOMES = """# spejder

A local helper.

<img src="static/brand-illustration.png" alt="spejder" width="120" />
"""

# S5 Empty: companions stripped of harvested remaining-command / dashboard encyclopedia.
_S5_EMPTY_CLI_NOTES = """# spejder.cli

Purpose and API only. No remaining-command flag catalog.
"""

_S5_EMPTY_DASHBOARD_NOTES = """# spejder.workflows.dashboard

Tabs and toolbars named. No score-badge / list-size / merge / promote-avoid internals.
"""

# S5 Failure: second user README path (existence is the Given; content unused).
_S5_FAILURE_SECOND_USER_README = PACKAGE_README.parent / "USER.md"


def _has_flag_catalog(text: str) -> bool:
    return any(flag in text for flag in REMAINING_FLAGS)


def _has_two_layout_encyclopedia(text: str) -> bool:
    return "Layout A" in text and "Layout B" in text


def _has_notes_internals(text: str) -> bool:
    return bool(re.search(r"(?m)^##\s+Notes\b", text))


def _has_score_badge_arithmetic(text: str) -> bool:
    return bool(re.search(r"n\s*\+\s*k/N|\(n\+k\)/N|split form", text, re.I))


def _has_list_size_internals(text: str) -> bool:
    return bool(re.search(r"Profile LIMIT|LIMIT `L`|list-size", text))


def _has_merge_dialog(text: str) -> bool:
    return bool(re.search(r"Merge.*modal|display-name field", text, re.I | re.S))


def _has_promote_avoid_rules(text: str) -> bool:
    """Promote/Avoid rule findability: dialog or user-touched, space-insensitive Yes/No/Cancel."""
    if "Promote" not in text or "Avoid" not in text:
        return False
    if "user-touched" in text:
        return True
    return bool(re.search(r"Yes\s*/\s*No\s*/\s*Cancel", text))


def _opening_or_what_it_is(text: str) -> str:
    prefix = text
    h2 = re.search(r"(?m)^##\s", text)
    if h2:
        prefix = text[: h2.start()]
    chunks = [prefix]
    for match in re.finditer(
        r"(?im)^##\s+(what it is|what spejder is|overview)\b.*?(?=^##\s|\Z)",
        text,
        re.S,
    ):
        chunks.append(match.group(0))
    return "\n".join(chunks)


def landing_states_what_the_product_does(text: str) -> bool:
    """S4: name and opening identity are not enough; outcomes must be stated."""
    return has_outcome_prose(text)


def has_outcome_prose(text: str) -> bool:
    blob = _opening_or_what_it_is(text)
    job_mail = bool(re.search(r"job e-?mails?|\.eml", blob, re.I))
    from_profile = bool(re.search(r"relevan|from a profile", blob, re.I)) and (
        "profile" in blob.lower()
    )
    triage_ok = bool(re.search(r"triag", blob, re.I)) and bool(
        re.search(r"browser|dashboard", blob, re.I)
    )
    return job_mail and from_profile and triage_ok


def _has_writing_list(text: str) -> bool:
    return bool(re.search(r"(?im)^##\s+Writing\b", text)) or (
        "Posts about" in text and "LinkedIn" in text
    )


def _has_quick_start(text: str) -> bool:
    lower = text.lower()
    python_ok = "python 3" in lower or "python3" in lower
    venv_ok = "venv" in lower or "virtualenv" in lower or "virtual environment" in lower
    install_ok = "pip install" in lower
    return (
        python_ok
        and venv_ok
        and install_ok
        and "init-profile" in text
        and "inbox" in lower
        and "process-inbox" in text
        and "serve-gui" in text
        and ("127.0.0.1" in text or "localhost" in lower)
    )


def _has_cli_route(text: str) -> bool:
    return bool(re.search(r"cli\.md", text))


def _has_dashboard_route(text: str) -> bool:
    return bool(re.search(r"dashboard\.md", text))


def _has_companies_dashboard_sentence(text: str) -> bool:
    """One-sentence / tab inventory naming Companies (not a bare substring)."""
    return bool(
        re.search(
            r"(?i)\bcompanies\b.{0,120}\btab\b|\btab\b.{0,120}\bcompanies\b"
            r"|\bcompanies\b.{0,80}\bcatalog\b|\bcatalog\b.{0,80}\bcompanies\b",
            text,
        )
    )


def _has_places_dashboard_sentence(text: str) -> bool:
    """One-sentence / tab inventory naming Places (word Places, not bare 'place')."""
    return bool(
        re.search(
            r"(?i)\bplaces\b.{0,120}\btab\b|\btab\b.{0,120}\bplaces\b"
            r"|\bplaces\b.{0,80}\bcatalog\b|\bcatalog\b.{0,80}\bplaces\b",
            text,
        )
    )


def _has_dashboard_one_screen(text: str) -> bool:
    lower = text.lower()
    named = (
        "tab" in lower
        and "toolbar" in lower
        and ("triage" in lower or "relevant" in lower)
        and ("apply" in lower or "applied" in lower)
        and "skill" in lower
        and _has_companies_dashboard_sentence(text)
        and _has_places_dashboard_sentence(text)
    )
    return named and _has_dashboard_route(text)


def _has_short_files_list(text: str) -> bool:
    return all(token in text for token in ("profile.json", "jobs.db", "inbox", "outbox"))


def _has_schema_table(text: str) -> bool:
    return bool(re.search(r"\|\s*Store\s*\|\s*Role", text))


def maintainer_dump_markers(text: str) -> list[str]:
    markers: list[str] = []
    if _has_flag_catalog(text):
        markers.append("remaining-command flag catalog")
    if _has_two_layout_encyclopedia(text):
        markers.append("two-layout encyclopedia")
    if _has_notes_internals(text):
        markers.append("Notes internals section")
    if _has_score_badge_arithmetic(text):
        markers.append("score-badge arithmetic")
    if _has_list_size_internals(text):
        markers.append("list-size internals")
    if _has_merge_dialog(text):
        markers.append("merge dialog")
    if _has_promote_avoid_rules(text):
        markers.append("promote/avoid rules")
    if _has_schema_table(text):
        markers.append("schema table")
    return markers


def missing_product_story(text: str) -> list[str]:
    missing: list[str] = []
    header_issues = composed_readme_header_issues(text)
    if header_issues:
        missing.append(
            f"first-row illustration then title then pitch ({'; '.join(header_issues)})"
        )
    if not has_outcome_prose(text):
        missing.append("outcome prose")
    if not _has_writing_list(text):
        missing.append("writing list")
    if not _has_quick_start(text):
        missing.append("quick start")
    if not _has_dashboard_one_screen(text):
        missing.append("dashboard one screen + dashboard notes route")
    if not _has_cli_route(text):
        missing.append("CLI notes route")
    if not _has_short_files_list(text):
        missing.append("short operator files list")
    return missing


def operator_product_page_problems(text: str) -> list[str]:
    """Empty iff the document is a valid operator product page (S1 Success Then)."""
    return missing_product_story(text) + maintainer_dump_markers(text)


def _cli_notes_text() -> str:
    if not CLI_NOTES.is_file():
        raise AssertionError(f"ADR-0013: missing CLI notes at {CLI_NOTES}")
    return CLI_NOTES.read_text(encoding="utf-8")


def _dashboard_notes_text() -> str:
    if not DASHBOARD_NOTES.is_file():
        raise AssertionError(f"ADR-0013: missing dashboard notes at {DASHBOARD_NOTES}")
    return DASHBOARD_NOTES.read_text(encoding="utf-8")


def _second_user_readme_paths() -> list[Path]:
    root = PACKAGE_README.parent
    return [
        path
        for path in (
            root / "USER.md",
            root / "docs" / "USER.md",
            root / "CONTRIBUTING.md",
        )
        if path.is_file()
    ]


def _has_remaining_command_flags(text: str) -> bool:
    return all(flag in text for flag in REMAINING_FLAGS)


def companion_harvest_gaps(cli_text: str, dashboard_text: str) -> list[str]:
    """Empty iff companions still hold the harvested remaining-command + dashboard encyclopedia."""
    gaps: list[str] = []
    if not _has_remaining_command_flags(cli_text):
        gaps.append("CLI notes missing remaining-command flags")
    if not _has_score_badge_arithmetic(dashboard_text):
        gaps.append("dashboard notes missing score-badge arithmetic")
    if not _has_list_size_internals(dashboard_text):
        gaps.append("dashboard notes missing list-size internals")
    if not _has_merge_dialog(dashboard_text):
        gaps.append("dashboard notes missing merge dialog")
    if not _has_promote_avoid_rules(dashboard_text):
        gaps.append("dashboard notes missing promote/avoid rules")
    return gaps


def is_competing_operator_product_story(text: str) -> bool:
    """Second operator product-story page: competing quick-start-and-outcomes landing."""
    return has_outcome_prose(text) and _has_quick_start(text)


def landing_regained_encyclopedia(text: str) -> bool:
    """Landing page regained remaining-command flags or dashboard internals (S5 Failure)."""
    return (
        _has_flag_catalog(text)
        or _has_score_badge_arithmetic(text)
        or _has_list_size_internals(text)
        or _has_merge_dialog(text)
        or _has_promote_avoid_rules(text)
    )


def s5_failure_state_is_invalid(
    *,
    landing_text: str,
    second_user_readmes: list[Path],
) -> bool:
    """S5 Failure Then: second user README or encyclopedia-on-landing is invalid."""
    return bool(second_user_readmes) or landing_regained_encyclopedia(landing_text)


class Adr0013S1FirstTimeHumanOpensProductPageTest(unittest.TestCase):
    def test_adr0013_s1_success_real_readme_is_operator_product_page(self):
        """ADR-0013 S1 Success: first-time human sees the full product-story set.

        Then: quiet composed header; outcomes; writing; how to run; one dashboard
        screen plus dashboard notes route; CLI notes route; short files list;
        no flag catalog / two-layout encyclopedia / Notes internals / score-badge
        arithmetic.
        """
        text = _readme_text()
        problems = operator_product_page_problems(text)
        self.assertEqual(
            problems,
            [],
            msg=(
                "ADR-0013 S1 Success: package README must be the operator product page "
                f"(full story, no maintainer dump); problems={problems!r}"
            ),
        )

    def test_adr0013_s1_failure_dump_without_story_is_not_product_page(self):
        """ADR-0013 S1 Failure: maintainer dump without the product-story set.

        Then: the landing page fails as the operator product page — dump present
        and the full product-story set missing.
        """
        problems = operator_product_page_problems(_S1_FAILURE_DUMP_README)
        dump = maintainer_dump_markers(_S1_FAILURE_DUMP_README)
        story_gaps = missing_product_story(_S1_FAILURE_DUMP_README)
        self.assertTrue(
            dump,
            msg="ADR-0013 S1 Failure fixture must contain maintainer dump markers",
        )
        self.assertTrue(
            story_gaps,
            msg="ADR-0013 S1 Failure fixture must lack the product-story set",
        )
        self.assertTrue(
            problems,
            msg=(
                "ADR-0013 S1 Failure: dump-without-story must fail the same product-page "
                "predicate used on the real README"
            ),
        )


class Adr0013S2RemainingCommandsViaCliNotesTest(unittest.TestCase):
    def test_adr0013_s2_success_readme_routes_to_cli_notes_without_flag_catalog(self):
        """ADR-0013 S2 Success: route to CLI notes; remaining flags stay off the landing page.

        Then: landing page contains a clear route to the CLI notes and does not list
        remaining command flags; CLI notes contain those remaining commands and flags;
        there is no second user README.
        """
        text = _readme_text()
        self.assertTrue(
            _has_cli_route(text),
            msg="ADR-0013 S2 Success: landing page must route to CLI notes (cli.md)",
        )
        for flag in REMAINING_FLAGS:
            self.assertNotIn(
                flag,
                text,
                msg=(
                    f"ADR-0013 S2 Success: remaining command flag {flag} must not be "
                    "listed on the landing page"
                ),
            )
        notes = _cli_notes_text()
        for flag in REMAINING_FLAGS:
            self.assertIn(
                flag,
                notes,
                msg=f"ADR-0013 S2 Success: CLI notes must contain remaining flag {flag}",
            )
        extras = _second_user_readme_paths()
        self.assertEqual(
            extras,
            [],
            msg=(
                "ADR-0013 S2 Success: no second user README "
                f"(USER.md / docs/USER.md / CONTRIBUTING.md); found {extras!r}"
            ),
        )

    def test_adr0013_s2_empty_route_does_not_inline_remaining_flags(self):
        """ADR-0013 S2 Empty route: no CLI notes pointer; flags still not inlined.

        Then: remaining command flags are still not on the landing page (inlining
        flags is not the repair); remaining commands stay in the CLI notes.
        """
        text = _S2_EMPTY_ROUTE_README
        self.assertFalse(
            _has_cli_route(text),
            msg="ADR-0013 S2 Empty route: Given is a landing page with no CLI notes pointer",
        )
        self.assertFalse(
            _has_flag_catalog(text),
            msg=(
                "ADR-0013 S2 Empty route: remaining command flags are still not on the "
                "landing page (inlining flags is not the repair)"
            ),
        )
        self.assertEqual(
            _S2_EMPTY_CLI_NOTES_DESTINATION,
            "cli.md",
            msg="ADR-0013 S2 Empty route: remaining commands belong in the CLI notes path",
        )
        for flag in REMAINING_FLAGS:
            self.assertIn(
                flag,
                _S2_EMPTY_CLI_NOTES,
                msg=(
                    f"ADR-0013 S2 Empty route: remaining command {flag} stays in CLI notes "
                    "(not inlined onto the no-route landing page)"
                ),
            )


class Adr0013S3DashboardOneScreenTest(unittest.TestCase):
    def test_adr0013_s3_success_landing_names_tabs_not_dashboard_internals(self):
        """ADR-0013 S3 Success: one dashboard screen; internals stay in notes.

        Then: landing page names the tabs and toolbars and gives one sentence each
        for triage, apply, skills, companies, and places, and includes a route to the
        dashboard notes; it does not explain score-badge arithmetic, list-size
        internals, the merge dialog, or promote/avoid rules.
        """
        text = _readme_text()
        lower = text.lower()
        self.assertRegex(
            text,
            r"(?i)\btabs\b",
            msg="ADR-0013 S3 Success: landing page must name the tabs",
        )
        self.assertRegex(
            text,
            r"(?i)\btoolbars?\b",
            msg="ADR-0013 S3 Success: landing page must name the toolbars",
        )
        self.assertTrue(
            "triage" in lower or "relevant" in lower,
            msg="ADR-0013 S3 Success: one sentence for triage",
        )
        self.assertTrue(
            "apply" in lower or "applied" in lower,
            msg="ADR-0013 S3 Success: one sentence for apply",
        )
        self.assertIn("skill", lower, msg="ADR-0013 S3 Success: one sentence for skills")
        self.assertTrue(
            _has_companies_dashboard_sentence(text),
            msg=(
                "ADR-0013 S3 Success: one sentence for companies "
                "(Companies named with tab/catalog inventory)"
            ),
        )
        self.assertTrue(
            _has_places_dashboard_sentence(text),
            msg=(
                "ADR-0013 S3 Success: one sentence for places "
                "(Places named with tab/catalog inventory; not bare 'place')"
            ),
        )
        self.assertTrue(
            _has_dashboard_route(text),
            msg="ADR-0013 S3 Success: landing page must route to dashboard notes",
        )
        self.assertFalse(
            _has_score_badge_arithmetic(text),
            msg="ADR-0013 S3 Success: must not explain score-badge arithmetic",
        )
        self.assertFalse(
            _has_list_size_internals(text),
            msg="ADR-0013 S3 Success: must not explain list-size internals",
        )
        self.assertFalse(
            _has_merge_dialog(text),
            msg="ADR-0013 S3 Success: must not explain the merge dialog",
        )
        self.assertFalse(
            _has_promote_avoid_rules(text),
            msg="ADR-0013 S3 Success: must not explain promote/avoid rules",
        )

    def test_adr0013_s3_failure_dump_on_landing_invalid_even_with_story(self):
        """ADR-0013 S3 Failure: flags/list-size/merge/promote-avoid on the landing page.

        Then: the landing page is invalid even when the product story is also present.
        """
        text = _S3_FAILURE_STORY_PLUS_DUMP
        self.assertTrue(
            has_outcome_prose(text) and _has_writing_list(text) and _has_quick_start(text),
            msg="ADR-0013 S3 Failure fixture must still carry product story",
        )
        dump = maintainer_dump_markers(text)
        self.assertTrue(
            _has_flag_catalog(text),
            msg="ADR-0013 S3 Failure: remaining-command flags on the landing page are invalid",
        )
        self.assertTrue(
            _has_list_size_internals(text),
            msg="ADR-0013 S3 Failure: list-size internals on the landing page are invalid",
        )
        self.assertTrue(
            _has_merge_dialog(text),
            msg="ADR-0013 S3 Failure: merge dialog on the landing page is invalid",
        )
        self.assertTrue(
            _has_promote_avoid_rules(text),
            msg="ADR-0013 S3 Failure: promote/avoid rules on the landing page are invalid",
        )
        self.assertTrue(
            dump,
            msg=(
                "ADR-0013 S3 Failure: story-plus-dump must fail as a landing page "
                f"(dump markers={dump!r})"
            ),
        )


class Adr0013S4OutcomesWithoutFeaturesHeadingTest(unittest.TestCase):
    def test_adr0013_s4_success_composed_header_and_outcome_prose_no_features_required(self):
        """ADR-0013 S4 Success: composed header and outcomes; Features heading not required.

        Then: visitor finds the centered first-row illustration, then the product
        name as the title, then the opening pitch, and outcome prose in the opening
        or what-it-is; a Features heading is not required.
        """
        text = _readme_text()
        issues = composed_readme_header_issues(text)
        self.assertEqual(
            issues,
            [],
            msg=(
                "ADR-0013 S4 Success: centered first-row illustration, then title, "
                f"then pitch, must be present; issues={issues!r}"
            ),
        )
        self.assertTrue(
            has_outcome_prose(text),
            msg=(
                "ADR-0013 S4 Success: outcome prose must live in the opening or "
                "what-it-is (Features heading is not required)"
            ),
        )
        # Do not assert ## Features exists — that heading is optional.

    def test_adr0013_s4_empty_no_features_heading_and_no_outcome_prose(self):
        """ADR-0013 S4 Empty: no Features heading and no outcome prose.

        Then: the landing page is invalid: name and opening identity are not enough
        without a statement of what the product does.
        """
        text = _S4_EMPTY_NO_FEATURES_NO_OUTCOMES
        self.assertRegex(
            text,
            r"(?im)^#\s*spejder\b",
            msg="ADR-0013 S4 Empty: product name identity is present",
        )
        self.assertTrue(
            opening_pitch(text),
            msg="ADR-0013 S4 Empty: opening identity is present",
        )
        self.assertFalse(
            landing_states_what_the_product_does(text),
            msg=(
                "ADR-0013 S4 Empty: landing page is invalid — name and opening "
                "identity are not enough without a statement of what the product does"
            ),
        )


class Adr0013S5CompanionNotesKeepHarvestedDetailTest(unittest.TestCase):
    def test_adr0013_s5_success_companions_keep_harvest_no_second_product_page(self):
        """ADR-0013 S5 Success: companions keep harvest; no second product page.

        Then: those notes still contain the remaining-command flags and the dashboard
        internals that left the landing page; they do not present a second operator
        product-story page (competing quick-start-and-outcomes landing); there is no
        second user README; the landing page still does not contain that encyclopedia.
        """
        landing = _readme_text()
        cli = _cli_notes_text()
        dashboard = _dashboard_notes_text()
        gaps = companion_harvest_gaps(cli, dashboard)
        self.assertEqual(
            gaps,
            [],
            msg=(
                "ADR-0013 S5 Success: companion notes must still contain remaining-command "
                f"flags and dashboard internals that left the landing page; gaps={gaps!r}"
            ),
        )
        self.assertFalse(
            is_competing_operator_product_story(cli),
            msg=(
                "ADR-0013 S5 Success: CLI notes must not be a second operator "
                "product-story page (competing quick-start-and-outcomes landing)"
            ),
        )
        self.assertFalse(
            is_competing_operator_product_story(dashboard),
            msg=(
                "ADR-0013 S5 Success: dashboard notes must not be a second operator "
                "product-story page (competing quick-start-and-outcomes landing)"
            ),
        )
        extras = _second_user_readme_paths()
        self.assertEqual(
            extras,
            [],
            msg=(
                "ADR-0013 S5 Success: no second user README "
                f"(USER.md / docs/USER.md / CONTRIBUTING.md); found {extras!r}"
            ),
        )
        self.assertFalse(
            landing_regained_encyclopedia(landing),
            msg=(
                "ADR-0013 S5 Success: landing page still must not contain the "
                "remaining-command / dashboard encyclopedia"
            ),
        )

    def test_adr0013_s5_empty_companions_missing_harvest_are_invalid(self):
        """ADR-0013 S5 Empty: companions without harvested encyclopedia are invalid.

        Then: those notes are invalid — remaining-command flags and dashboard
        internals that left the landing page must still be present; deleting that
        harvested encyclopedia is not the cut.
        """
        gaps = companion_harvest_gaps(_S5_EMPTY_CLI_NOTES, _S5_EMPTY_DASHBOARD_NOTES)
        self.assertTrue(
            gaps,
            msg=(
                "ADR-0013 S5 Empty: companions missing remaining-command flags or "
                "dashboard internals are invalid (deleting harvested encyclopedia "
                "is not the cut)"
            ),
        )

    def test_adr0013_s5_failure_second_readme_or_landing_encyclopedia_invalid(self):
        """ADR-0013 S5 Failure: second user README or encyclopedia back on landing.

        Then: that state is invalid (second user README exists, or the landing page
        regained remaining-command flags or score-badge / list-size / merge /
        promote-avoid internals).
        """
        self.assertTrue(
            s5_failure_state_is_invalid(
                landing_text=_S3_FAILURE_STORY_PLUS_DUMP,
                second_user_readmes=[],
            ),
            msg=(
                "ADR-0013 S5 Failure: landing that regained remaining-command flags or "
                "dashboard internals is invalid"
            ),
        )
        self.assertTrue(
            s5_failure_state_is_invalid(
                landing_text=_readme_text(),
                second_user_readmes=[_S5_FAILURE_SECOND_USER_README],
            ),
            msg="ADR-0013 S5 Failure: a second user README for the split is invalid",
        )


if __name__ == "__main__":
    unittest.main()
