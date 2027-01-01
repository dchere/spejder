"""ADR-0014 use-case tests: position skill post-extract Hybrid remap.

Integration / scenario tests only. Product outcome is the job's accepted skills
after the post-extract mapper (quality → deterministic Merge → blocked /
malformed / toxicity for non-merged only → accept truly new). Fixtures inject
raw extract candidates; no live LLM. Missing seams fail as AssertionError
(not collection / import errors).
"""

from __future__ import annotations

import importlib
import os
import tempfile
import unittest
from typing import Callable, Mapping, Sequence

from spejder.config import AppConfig
from spejder.db import ensure_db
from spejder.extractors.skill_extractor.bad_cloud import ingest_blocked_skill
from spejder.extractors.skill_extractor.normalization import _normalize_skill_name


def _keys(skills: Sequence[str]) -> set[str]:
    out: set[str] = set()
    for raw in skills:
        name = _normalize_skill_name(str(raw))
        if name:
            out.add(name.lower())
    return out


def _require_post_extract_mapper() -> Callable[..., list[str]]:
    """Load ADR-0014 post-extract Hybrid mapper seam (AssertionError if missing).

    Expected contract:

    map_post_extract_skills(
        candidates,
        *,
        catalog=(),
        same_job=(),
        aliases=None,
        profile=None,
        db_path="",
    ) -> list[str]

    - ``candidates``: raw extract skill names for one job (pre-mapper).
    - ``catalog``: existing good catalog forms available for Merge.
    - ``same_job``: already-extracted good forms for the same job.
    - ``aliases``: optional explicit alias map (normalized key → target display
      form). Hypernym-style merges are allowed only when an alias says so.
    - Order locked by ADR-0014: phrase-quality / inadequate → confident
      deterministic Merge onto catalog or same_job → blocked / malformed /
      toxicity only for names that did **not** merge → accept truly new.
    - Merge is deterministic only (no model remap). Unconfident near-forms stay
      as new subject to remaining filters. False-merge class is refused
      (extra content token; distinct prefix/stem; hypernym without alias).
    - Return value: accepted skill display names for the job after the mapper.
    """
    searched = [
        "spejder.extractors.skill_extractor",
        "spejder.extractors.skill_extractor.filtering",
    ]
    try:
        importlib.import_module("spejder.extractors.skill_extractor.post_extract_map")
        searched.append("spejder.extractors.skill_extractor.post_extract_map")
    except ImportError:
        pass
    for name in searched:
        mod = importlib.import_module(name)
        fn = getattr(mod, "map_post_extract_skills", None)
        if callable(fn):
            return fn
    raise AssertionError(
        "ADR-0014: post-extract Hybrid mapper seam missing — expected "
        "map_post_extract_skills on skill_extractor (or post_extract_map / "
        "filtering)"
    )


def _run_mapper(
    mapper: Callable[..., list[str]],
    candidates: Sequence[str],
    *,
    catalog: Sequence[str] = (),
    same_job: Sequence[str] = (),
    aliases: Mapping[str, str] | None = None,
    profile: AppConfig | None = None,
    db_path: str = "",
) -> list[str]:
    return list(
        mapper(
            list(candidates),
            catalog=list(catalog),
            same_job=list(same_job),
            aliases=dict(aliases) if aliases is not None else None,
            profile=profile,
            db_path=db_path,
        )
    )


class _Adr0014Case(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self._tmpdir.name, "jobs.db")
        ensure_db(self.db_path)
        self._mapper: Callable[..., list[str]] | None = None

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def mapper(self) -> Callable[..., list[str]]:
        if self._mapper is None:
            self._mapper = _require_post_extract_mapper()
        return self._mapper


# ---------------------------------------------------------------------------
# S1 — Confident near-form remaps to the existing good form
# ---------------------------------------------------------------------------


class Adr0014S1SuccessTest(_Adr0014Case):
    def test_adr0014_s1_success_confident_near_form_remaps_not_kept_as_new(self):
        """ADR-0014 S1 Success: confident near-form ends as existing good form; near-form not new."""
        accepted = _run_mapper(
            self.mapper(),
            candidates=["Pyhton"],
            catalog=["Python"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertIn(
            "python",
            keys,
            msg=(
                "ADR-0014 S1 Success: the skill ends as that existing good form "
                "(catalog Python)"
            ),
        )
        self.assertNotIn(
            "pyhton",
            keys,
            msg=(
                "ADR-0014 S1 Success: the near-form is not kept as a new skill"
            ),
        )


class Adr0014S1FailureTest(_Adr0014Case):
    def test_adr0014_s1_failure_post_merge_filters_do_not_drop_merged_skill(self):
        """ADR-0014 S1 Failure: after Merge, blocked/malformed/toxicity do not drop/rewrite merged skill."""
        # Near-form would be toxic / blocked if filters ran against it; after
        # confident Merge onto catalog Python, those filters must not undo it.
        ingest_blocked_skill("Pyhton", self.db_path)
        profile = AppConfig(
            blocked_skills=["Pyhton"],
            skill_bigram_toxicity_threshold=0.1,
        )
        accepted = _run_mapper(
            self.mapper(),
            candidates=["Pyhton", "sql?"],
            catalog=["Python"],
            profile=profile,
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertIn(
            "python",
            keys,
            msg=(
                "ADR-0014 S1 Failure: blocked / malformed / toxicity do not drop "
                "or rewrite the merged skill"
            ),
        )
        self.assertNotIn(
            "pyhton",
            keys,
            msg=(
                "ADR-0014 S1 Failure: merged outcome stays the existing good form, "
                "not the near-form"
            ),
        )
        self.assertNotIn(
            "sql?",
            keys,
            msg=(
                "ADR-0014 S1 Failure: blocked / malformed / toxicity apply only to "
                "names that did not merge"
            ),
        )
        self.assertNotIn(
            "sql",
            keys,
            msg=(
                "ADR-0014 S1 Failure: malformed non-merged name must not be "
                "accepted as new"
            ),
        )


# ---------------------------------------------------------------------------
# S2 — Weak or inadequate phrase is dropped
# ---------------------------------------------------------------------------


class Adr0014S2SuccessTest(_Adr0014Case):
    def test_adr0014_s2_success_weak_phrase_absent_not_new_not_catalog_form(self):
        """ADR-0014 S2 Success: weak/inadequate phrase absent; not new; not catalog/same-job form."""
        accepted = _run_mapper(
            self.mapper(),
            candidates=["our team culture"],
            catalog=["Python"],
            same_job=["Docker"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertNotIn(
            "our team culture",
            keys,
            msg=(
                "ADR-0014 S2 Success: the phrase is absent from the job's "
                "accepted skills"
            ),
        )
        # Weak phrase must not sneak in under any accepted token.
        joined = " ".join(keys)
        self.assertNotIn(
            "culture",
            joined,
            msg=(
                "ADR-0014 S2 Success: it is not present as a new skill and is "
                "not present as any catalog or same-job skill form"
            ),
        )
        self.assertNotIn(
            "python",
            keys,
            msg=(
                "ADR-0014 S2 Success: weak phrase must not attach as a catalog form"
            ),
        )
        self.assertNotIn(
            "docker",
            keys,
            msg=(
                "ADR-0014 S2 Success: weak phrase must not attach as a same-job form"
            ),
        )


class Adr0014S2FailureTest(_Adr0014Case):
    def test_adr0014_s2_failure_quality_before_merge_no_catalog_substitute(self):
        """ADR-0014 S2 Failure: weak phrase with plausible Merge-first target still absent; no substitute."""
        # "our kubernetes" fails phrase-quality (pronoun lead) but would be a
        # plausible near-form of catalog Kubernetes if Merge ran first.
        accepted = _run_mapper(
            self.mapper(),
            candidates=["our kubernetes"],
            catalog=["Kubernetes"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertNotIn(
            "our kubernetes",
            keys,
            msg=(
                "ADR-0014 S2 Failure: the phrase is absent from the job's "
                "accepted skills"
            ),
        )
        self.assertFalse(
            any("kubernetes" in k or "kubernet" in k for k in keys),
            msg=(
                "ADR-0014 S2 Failure: no catalog or same-job skill form is added "
                "or substituted for it"
            ),
        )


# ---------------------------------------------------------------------------
# S3 — Truly novel skill with no confident merge target
# ---------------------------------------------------------------------------


class Adr0014S3SuccessTest(_Adr0014Case):
    def test_adr0014_s3_success_truly_novel_accepted_as_new(self):
        """ADR-0014 S3 Success: truly novel, quality ok, non-merged filters pass → accepted as new."""
        accepted = _run_mapper(
            self.mapper(),
            candidates=["Zig"],
            catalog=["Python", "Docker"],
            same_job=["Kubernetes"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertIn(
            "zig",
            keys,
            msg="ADR-0014 S3 Success: the skill is accepted as a new skill",
        )


class Adr0014S3FailureTest(_Adr0014Case):
    def test_adr0014_s3_failure_non_merged_blocked_malformed_toxicity_not_new(self):
        """ADR-0014 S3 Failure: no merge target; quality ok; fails blocked/malformed/toxicity → not new."""
        ingest_blocked_skill("legacynoise", self.db_path)
        profile = AppConfig(
            blocked_skills=["BlockedSkill"],
            skill_bigram_toxicity_threshold=0.1,
        )
        accepted = _run_mapper(
            self.mapper(),
            candidates=["BlockedSkill", "sql?", "legacynoise"],
            catalog=["Python"],
            profile=profile,
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertNotIn(
            "blockedskill",
            keys,
            msg="ADR-0014 S3 Failure: the skill is not accepted as new (blocked)",
        )
        self.assertNotIn(
            "sql?",
            keys,
            msg="ADR-0014 S3 Failure: the skill is not accepted as new (malformed)",
        )
        self.assertNotIn(
            "sql",
            keys,
            msg=(
                "ADR-0014 S3 Failure: malformed non-merged name must not normalize "
                "into an accepted new skill"
            ),
        )
        self.assertNotIn(
            "legacynoise",
            keys,
            msg="ADR-0014 S3 Failure: the skill is not accepted as new (toxicity)",
        )


# ---------------------------------------------------------------------------
# S4 — False merge refused; unconfident near-form stays as new
# ---------------------------------------------------------------------------


class Adr0014S4SuccessTest(_Adr0014Case):
    def test_adr0014_s4_success_false_merge_class_stays_distinct(self):
        """ADR-0014 S4 Success: false-merge class stays distinct (extra token / prefix-stem / hypernym)."""
        accepted = _run_mapper(
            self.mapper(),
            candidates=[
                "spring boot security",
                "javascript",
                "database",
            ],
            catalog=["spring boot", "java", "PostgreSQL"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)

        # Extra content token: longer multi-token must not collapse onto shorter.
        self.assertIn(
            "spring boot security",
            keys,
            msg=(
                "ADR-0014 S4 Success: longer multi-token with an extra content "
                "token stays distinct"
            ),
        )
        self.assertNotIn(
            "spring boot",
            keys,
            msg=(
                "ADR-0014 S4 Success: Merge does not collapse the longer name "
                "onto the shorter catalog form"
            ),
        )

        # Distinct prefix / stem pair.
        self.assertIn(
            "javascript",
            keys,
            msg=(
                "ADR-0014 S4 Success: distinct prefix/stem pair stays distinct "
                "(javascript)"
            ),
        )
        self.assertNotIn(
            "java",
            keys,
            msg=(
                "ADR-0014 S4 Success: Merge does not collapse javascript onto java"
            ),
        )

        # Hypernym with no explicit alias.
        self.assertIn(
            "database",
            keys,
            msg=(
                "ADR-0014 S4 Success: hypernym with no explicit alias stays distinct"
            ),
        )
        self.assertNotIn(
            "postgresql",
            keys,
            msg=(
                "ADR-0014 S4 Success: Merge does not collapse hypernym onto "
                "broader/specific catalog label without an alias"
            ),
        )


class Adr0014S4FailureTest(_Adr0014Case):
    def test_adr0014_s4_failure_unconfident_near_form_merge_does_not_replace(self):
        """ADR-0014 S4 Failure: unconfident near-form — Merge does not replace; existing membership unchanged."""
        # Related but not confident: truncated stem that is not a confident
        # near-form of catalog Python; Merge must not force the catalog form.
        accepted = _run_mapper(
            self.mapper(),
            candidates=["Pyth"],
            catalog=["Python"],
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertNotIn(
            "python",
            keys,
            msg=(
                "ADR-0014 S4 Failure: Merge does not replace the near-form with "
                "the existing catalog or same-job form; the existing form's "
                "membership is unchanged by Merge for that candidate"
            ),
        )
        # Candidate may remain as new (subject to later filters) or be dropped
        # by phrasing — either way Merge must not introduce catalog Python.
        if "pyth" in keys:
            self.assertNotEqual(
                keys,
                {"python"},
                msg=(
                    "ADR-0014 S4 Failure: unconfident near-form must not be "
                    "forced onto the catalog form"
                ),
            )


class Adr0014S4ConflictAliasTest(_Adr0014Case):
    def test_adr0014_s4_conflict_alias_allows_hypernym_style_merge(self):
        """ADR-0014 S4 conflict/alias: explicit alias allows hypernym-style merge onto aliased target."""
        accepted = _run_mapper(
            self.mapper(),
            candidates=["database"],
            catalog=["PostgreSQL"],
            aliases={"database": "PostgreSQL"},
            profile=AppConfig(),
            db_path=self.db_path,
        )
        keys = _keys(accepted)
        self.assertIn(
            "postgresql",
            keys,
            msg=(
                "ADR-0014 S4 conflict/alias: Deterministic Merge maps the name "
                "onto the aliased target"
            ),
        )
        self.assertNotIn(
            "database",
            keys,
            msg=(
                "ADR-0014 S4 conflict/alias: the hard hypernym refuse does not "
                "apply when that explicit alias allows the merge"
            ),
        )


if __name__ == "__main__":
    unittest.main()
