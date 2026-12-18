"""ADR-0017 use-case tests: operator profile full seed and field defaults.

Integration / scenario tests only. Production seams via init_profile, profile
load/save, learning first-persist, report HTML render, and the package seed.
Missing seams fail as AssertionError (not collection / import errors).
"""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from spejder.config import AppConfig
from spejder.core import DEFAULT_PROFILE_PATH, load_runtime_profile
from spejder.db import ensure_db
from spejder.jobs.profile import update_profile_from_db_signals
from spejder.managers.dashboard_manager import _render_html_dashboard
from spejder.workflows.profile import init_profile

SEED_PATH = Path(DEFAULT_PROFILE_PATH)

# Place catalog is database-owned; these must not appear in the seed or first write.
_PLACE_CATALOG_PROFILE_KEYS = frozenset(
    {
        "places",
        "place_catalog",
        "place_catalog_rows",
        "known_places",
        "preferred_places",
        "place_starting_rows",
        "places_seed",
    }
)

# Learning / keyword update may intentionally change these on first persist.
_LEARNING_INTENTIONAL_KEYS = frozenset(
    {
        "learned_include_keywords",
        "learned_exclude_keywords",
        "missing_skills_suggestions",
    }
)


def _read_json(path: str | Path) -> dict:
    with open(path, encoding="utf-8") as handle:
        data = json.load(handle)
    if not isinstance(data, dict):
        raise AssertionError(f"ADR-0017: expected a JSON object at {path}")
    return data


def _full_seed() -> dict:
    return _read_json(SEED_PATH)


def _code_field_defaults() -> dict:
    return AppConfig().model_dump()


def _starting_template_schema_keys() -> frozenset[str]:
    return frozenset(AppConfig.model_fields.keys())


def _json_values_equal(left, right) -> bool:
    if left == right:
        return True
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        return float(left) == float(right)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(
            _json_values_equal(a, b) for a, b in zip(left, right)
        )
    if isinstance(left, dict) and isinstance(right, dict):
        if set(left) != set(right):
            return False
        return all(_json_values_equal(left[key], right[key]) for key in left)
    return False


def _profiles_match(
    on_disk: dict,
    seed: dict,
    *,
    intentional_keys: frozenset[str] = frozenset(),
) -> bool:
    """True when on-disk keys/values match the full seed, ignoring intentional overlays."""
    if set(on_disk.keys()) != set(seed.keys()):
        return False
    for key, expected in seed.items():
        if key in intentional_keys:
            continue
        if not _json_values_equal(on_disk.get(key), expected):
            return False
    return True


def _seed_keys_match_starting_template(seed: dict) -> bool:
    """Keep-current seed-key gate: every schema key present; no stale keys."""
    seed_keys = set(seed.keys())
    schema_keys = set(_starting_template_schema_keys())
    return seed_keys == schema_keys


class Adr0017TempDirTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.profile_path = os.path.join(self.tmpdir, "profile.json")
        self.db_path = os.path.join(self.tmpdir, "jobs.db")
        self.report_dir = os.path.join(self.tmpdir, "outbox")
        os.makedirs(self.report_dir, exist_ok=True)

    def tearDown(self):
        self._tmpdir.cleanup()


# ---------------------------------------------------------------------------
# S1 — Init writes the full seed
# ---------------------------------------------------------------------------


class TestAdr0017S1InitWritesFullSeed(Adr0017TempDirTest):
    def test_adr0017_s1_success_init_on_disk_matches_full_seed(self):
        """ADR-0017 S1 Success: after init, on-disk profile matches full seed keys/values.

        Given: no operator profile file exists
        When: operator runs init to create the profile
        Then: after first write, the on-disk profile matches the full seed’s keys
        and values (except that action’s intentional changes)
        """
        self.assertFalse(
            os.path.exists(self.profile_path),
            msg="ADR-0017 S1 Success: Given requires no operator profile file",
        )
        seed = _full_seed()

        init_profile(path=self.profile_path)

        self.assertTrue(
            os.path.exists(self.profile_path),
            msg="ADR-0017 S1 Success: init must create the profile file",
        )
        on_disk = _read_json(self.profile_path)
        self.assertTrue(
            _profiles_match(on_disk, seed),
            msg=(
                "ADR-0017 S1 Success: after first write, the on-disk profile must "
                "match the full seed’s keys and values (init has no intentional "
                f"key changes); seed_keys={sorted(seed)} disk_keys={sorted(on_disk)}"
            ),
        )

    def test_adr0017_s1_failure_init_not_field_defaults_alone(self):
        """ADR-0017 S1 Failure: after init, on-disk is not code field defaults alone.

        Given: no operator profile file; code field defaults differ from the full
        seed on at least one value
        When: operator runs init to create the profile
        Then: after first write, the on-disk profile is not equal to code field
        defaults alone
        """
        seed = _full_seed()
        defaults = _code_field_defaults()
        differing = [
            key
            for key in set(seed) & set(defaults)
            if not _json_values_equal(seed[key], defaults[key])
        ]
        self.assertTrue(
            differing,
            msg=(
                "ADR-0017 S1 Failure: Given requires code field defaults to differ "
                "from the full seed on at least one value"
            ),
        )
        self.assertFalse(os.path.exists(self.profile_path))

        init_profile(path=self.profile_path)

        on_disk = _read_json(self.profile_path)
        self.assertFalse(
            _json_values_equal(on_disk, defaults),
            msg=(
                "ADR-0017 S1 Failure that matters: after first write, the on-disk "
                "profile must not equal code field defaults alone "
                f"(seed differs on {differing!r})"
            ),
        )


# ---------------------------------------------------------------------------
# S2 — First write from any other entry uses the full seed
# ---------------------------------------------------------------------------


class TestAdr0017S2FirstWriteOtherEntry(Adr0017TempDirTest):
    def test_adr0017_s2_success_learning_first_persist_matches_full_seed(self):
        """ADR-0017 S2 Success: first non-init persist matches full seed (except intentional).

        Given: profile file is missing; an action other than init will persist
        When: that action writes the profile (learning / DB-signal update)
        Then: after first write, on-disk matches the full seed’s keys and values
        except keys that action intentionally changed
        """
        self.assertFalse(os.path.exists(self.profile_path))
        ensure_db(self.db_path)
        seed = _full_seed()

        update_profile_from_db_signals(self.db_path, self.profile_path)

        self.assertTrue(
            os.path.exists(self.profile_path),
            msg="ADR-0017 S2 Success: first persist must create the profile file",
        )
        on_disk = _read_json(self.profile_path)
        self.assertTrue(
            _profiles_match(
                on_disk, seed, intentional_keys=_LEARNING_INTENTIONAL_KEYS
            ),
            msg=(
                "ADR-0017 S2 Success: after first write, the on-disk profile must "
                "match the full seed’s keys and values except intentional learning "
                f"keys {_LEARNING_INTENTIONAL_KEYS}; "
                f"seed_keys={sorted(seed)} disk_keys={sorted(on_disk)}"
            ),
        )

    def test_adr0017_s2_failure_first_persist_not_field_defaults_alone(self):
        """ADR-0017 S2 Failure: first persist after empty-as-missing is not defaults alone.

        Given: profile missing; prior in-memory load used the seed; learning would
        treat missing as empty; code field defaults differ from the full seed
        When: that path performs the first persist
        Then: after first write, on-disk is not equal to code field defaults alone
        """
        seed = _full_seed()
        defaults = _code_field_defaults()
        differing = [
            key
            for key in set(seed) & set(defaults)
            if not _json_values_equal(seed[key], defaults[key])
        ]
        self.assertTrue(
            differing,
            msg=(
                "ADR-0017 S2 Failure: Given requires code field defaults to differ "
                "from the full seed on at least one value"
            ),
        )
        self.assertFalse(os.path.exists(self.profile_path))

        # Prior in-memory load used the seed (no file created).
        runtime = load_runtime_profile(self.profile_path)
        self.assertTrue(
            len(runtime.known_skill_patterns or []) > 0,
            msg="ADR-0017 S2 Failure: prior in-memory load must use the full seed",
        )
        self.assertFalse(
            os.path.exists(self.profile_path),
            msg="ADR-0017 S2 Failure: in-memory load must not create the profile file",
        )

        ensure_db(self.db_path)
        update_profile_from_db_signals(self.db_path, self.profile_path)

        on_disk = _read_json(self.profile_path)
        self.assertFalse(
            _json_values_equal(on_disk, defaults),
            msg=(
                "ADR-0017 S2 Failure that matters: after first write, the on-disk "
                "profile must not equal code field defaults alone "
                f"(seed differs on {differing!r})"
            ),
        )


# ---------------------------------------------------------------------------
# S3 — Load without a file stays in memory
# ---------------------------------------------------------------------------


class TestAdr0017S3LoadWithoutFile(Adr0017TempDirTest):
    def test_adr0017_s3_success_load_uses_full_seed_in_memory(self):
        """ADR-0017 S3 Success: load with no file uses the full seed in memory.

        Given: profile file is missing
        When: operator loads configuration without saving
        Then: after load without saving, runtime uses the full seed in memory
        """
        self.assertFalse(os.path.exists(self.profile_path))
        seed = _full_seed()

        runtime = load_runtime_profile(self.profile_path)
        runtime_dump = runtime.model_dump()

        for key, expected in seed.items():
            self.assertTrue(
                _json_values_equal(runtime_dump.get(key), expected),
                msg=(
                    "ADR-0017 S3 Success: runtime must use the full seed in memory "
                    f"(mismatch on {key!r})"
                ),
            )

    def test_adr0017_s3_failure_load_does_not_create_profile_file(self):
        """ADR-0017 S3 Failure: load without saving does not create a profile file.

        Given: profile file is missing
        When: operator loads configuration without saving
        Then: after that load, no operator profile file exists
        """
        self.assertFalse(os.path.exists(self.profile_path))

        load_runtime_profile(self.profile_path)

        self.assertFalse(
            os.path.exists(self.profile_path),
            msg=(
                "ADR-0017 S3 Failure that matters: after load without saving, no "
                "operator profile file exists"
            ),
        )


# ---------------------------------------------------------------------------
# S4 — Code field defaults fill gaps on an existing profile
# ---------------------------------------------------------------------------


class TestAdr0017S4FieldDefaultsGapFill(Adr0017TempDirTest):
    def test_adr0017_s4_success_gap_fill_from_field_defaults_not_seed(self):
        """ADR-0017 S4 Success: missing keys fill from code field defaults, not seed.

        Given: an existing profile file is missing some starting-template keys
        When: operator loads the profile
        Then: missing keys are filled from code field defaults for runtime (not by
        re-merging from the seed)
        """
        seed = _full_seed()
        defaults = _code_field_defaults()
        probe_key = "known_skill_patterns"
        self.assertTrue(
            probe_key in seed and probe_key in defaults,
            msg="ADR-0017 S4 Success: probe key must exist on seed and schema",
        )
        self.assertFalse(
            _json_values_equal(seed[probe_key], defaults[probe_key]),
            msg=(
                "ADR-0017 S4 Success: Given requires a key whose code field default "
                "differs from the seed so re-merge is detectable"
            ),
        )

        thin = {"min_score": 9.0, "server_port": 9999}
        with open(self.profile_path, "w", encoding="utf-8") as handle:
            json.dump(thin, handle)

        runtime = AppConfig.load(self.profile_path)
        runtime_dump = runtime.model_dump()

        self.assertTrue(
            _json_values_equal(runtime_dump.get(probe_key), defaults[probe_key]),
            msg=(
                "ADR-0017 S4 Success: missing keys must be filled from code field "
                f"defaults for runtime (got {runtime_dump.get(probe_key)!r}, "
                f"default {defaults[probe_key]!r})"
            ),
        )
        self.assertFalse(
            _json_values_equal(runtime_dump.get(probe_key), seed[probe_key]),
            msg=(
                "ADR-0017 S4 Success: ordinary load must not re-merge missing keys "
                "from the seed"
            ),
        )
        self.assertEqual(runtime.min_score, 9.0)
        self.assertEqual(runtime.server_port, 9999)

    def test_adr0017_s4_failure_gap_fill_does_not_rewrite_on_disk(self):
        """ADR-0017 S4 Failure: gap-fill is runtime-only; on-disk stays incomplete.

        Given: existing profile missing keys; defaults differ from seed
        When: operator loads the profile
        Then: on-disk is not rewritten to equal code field defaults alone; gap-fill
        applies in runtime only
        """
        seed = _full_seed()
        defaults = _code_field_defaults()
        differing = [
            key
            for key in set(seed) & set(defaults)
            if not _json_values_equal(seed[key], defaults[key])
        ]
        self.assertTrue(
            differing,
            msg=(
                "ADR-0017 S4 Failure: Given requires code field defaults to differ "
                "from the full seed on at least one value"
            ),
        )

        thin = {"min_score": 9.0}
        with open(self.profile_path, "w", encoding="utf-8") as handle:
            json.dump(thin, handle)
        before = _read_json(self.profile_path)

        AppConfig.load(self.profile_path)
        after = _read_json(self.profile_path)

        self.assertEqual(
            after,
            before,
            msg=(
                "ADR-0017 S4 Failure that matters: gap-fill must not rewrite the "
                "on-disk profile"
            ),
        )
        self.assertFalse(
            _json_values_equal(after, defaults),
            msg=(
                "ADR-0017 S4 Failure that matters: on-disk profile must not be "
                "rewritten to equal code field defaults alone"
            ),
        )


# ---------------------------------------------------------------------------
# S5 — Seed keys stay aligned with the starting template
# ---------------------------------------------------------------------------


class TestAdr0017S5SeedKeyKeepCurrent(unittest.TestCase):
    def test_adr0017_s5_success_seed_keys_match_starting_template(self):
        """ADR-0017 S5 Success: keep-current seed-key check passes on the full seed.

        Given: the full seed matches the starting-template profile schema
        When: keep-current seed-key check runs
        Then: the check passes
        """
        seed = _full_seed()
        self.assertTrue(
            _seed_keys_match_starting_template(seed),
            msg=(
                "ADR-0017 S5 Success: keep-current seed-key check must pass — every "
                "starting-template key present and no stale seed keys; "
                f"missing={sorted(_starting_template_schema_keys() - set(seed))} "
                f"stale={sorted(set(seed) - _starting_template_schema_keys())}"
            ),
        )

    def test_adr0017_s5_failure_check_fails_on_missing_or_stale_key(self):
        """ADR-0017 S5 Failure: keep-current check fails when seed drifts.

        Given: the full seed is missing an expected key, or still contains a removed key
        When: keep-current seed-key check runs
        Then: the check fails
        """
        schema_keys = _starting_template_schema_keys()
        self.assertTrue(
            schema_keys,
            msg="ADR-0017 S5 Failure: starting-template schema must expose keys",
        )

        missing_expected = {"__not_a_real_seed_key__": True}
        self.assertFalse(
            _seed_keys_match_starting_template(missing_expected),
            msg=(
                "ADR-0017 S5 Failure that matters: keep-current check must fail when "
                "the seed is missing expected starting-template keys"
            ),
        )

        stale = {key: True for key in schema_keys}
        stale["__removed_stale_seed_key__"] = True
        self.assertFalse(
            _seed_keys_match_starting_template(stale),
            msg=(
                "ADR-0017 S5 Failure that matters: keep-current check must fail when "
                "the seed still contains a removed key"
            ),
        )

        incomplete = {key: True for key in list(schema_keys)[:-1]}
        self.assertFalse(
            _seed_keys_match_starting_template(incomplete),
            msg=(
                "ADR-0017 S5 Failure that matters: keep-current check must fail when "
                "an expected starting-template key is missing"
            ),
        )


# ---------------------------------------------------------------------------
# S6 — Places stay out of the profile seed
# ---------------------------------------------------------------------------


class TestAdr0017S6PlacesNotInSeed(Adr0017TempDirTest):
    def test_adr0017_s6_success_seed_has_no_place_catalog_data(self):
        """ADR-0017 S6 Success: full seed does not store place catalog data.

        Given: operator uses the full seed as the starting profile
        When: inspects what the seed carries for places
        Then: place catalog data is not stored in the seed; places remain database-owned
        """
        seed = _full_seed()
        present = sorted(_PLACE_CATALOG_PROFILE_KEYS & set(seed.keys()))
        self.assertEqual(
            present,
            [],
            msg=(
                "ADR-0017 S6 Success: place catalog data must not be stored in the "
                f"seed (found keys {present})"
            ),
        )

    def test_adr0017_s6_failure_first_write_has_no_place_catalog_fields(self):
        """ADR-0017 S6 Failure: first write has no place-catalog fields or rows.

        Given: profile file is missing
        When: operator performs a first write of the profile (full seed via init)
        Then: written profile has no place-catalog fields or place starting rows;
        places remain only in the database
        """
        self.assertFalse(os.path.exists(self.profile_path))

        init_profile(path=self.profile_path)

        on_disk = _read_json(self.profile_path)
        present = sorted(_PLACE_CATALOG_PROFILE_KEYS & set(on_disk.keys()))
        self.assertEqual(
            present,
            [],
            msg=(
                "ADR-0017 S6 Failure that matters: written profile must have no "
                f"place-catalog fields or place starting rows (found {present})"
            ),
        )


# ---------------------------------------------------------------------------
# S7 — Report HTML does not create a profile file
# ---------------------------------------------------------------------------


class TestAdr0017S7ReportDoesNotCreateProfile(Adr0017TempDirTest):
    def _generate_report_html_only(self) -> str:
        ensure_db(self.db_path)
        report_path = os.path.join(self.report_dir, "report.html")
        # In-memory profile only — report HTML generation must not persist a file.
        _render_html_dashboard(
            [],
            [],
            [],
            report_path,
            "Positions Report",
            runtime_profile=load_runtime_profile(self.profile_path),
            db_path=self.db_path,
        )
        return report_path

    def test_adr0017_s7_success_report_completes_while_profile_missing(self):
        """ADR-0017 S7 Success: report HTML completes while profile file is missing.

        Given: profile file is missing
        When: operator generates report HTML only
        Then: report HTML generation completes while the profile file is still missing
        """
        self.assertFalse(os.path.exists(self.profile_path))

        report_path = self._generate_report_html_only()

        self.assertTrue(
            os.path.exists(report_path),
            msg="ADR-0017 S7 Success: report HTML generation must complete",
        )
        self.assertFalse(
            os.path.exists(self.profile_path),
            msg=(
                "ADR-0017 S7 Success: report HTML generation must complete while "
                "the profile file is still missing"
            ),
        )

    def test_adr0017_s7_failure_report_only_leaves_no_profile_file(self):
        """ADR-0017 S7 Failure: after report HTML only, no operator profile exists.

        Given: profile file is missing
        When: operator generates report HTML only
        Then: after report HTML only, no operator profile file exists
        """
        self.assertFalse(os.path.exists(self.profile_path))

        self._generate_report_html_only()

        self.assertFalse(
            os.path.exists(self.profile_path),
            msg=(
                "ADR-0017 S7 Failure that matters: after report HTML only, no "
                "operator profile file exists"
            ),
        )


if __name__ == "__main__":
    unittest.main()
