"""ADR-0014 post-extract Hybrid mapper for position skills.

Order: phrase-quality / inadequate → deterministic Merge when confident →
blocked / malformed / toxicity only for non-merged names → accept truly new.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence

from spejder.config import AppConfig
from spejder.db import count_bad_ngrams

from .bad_cloud import resolve_toxicity_threshold, toxicity_scores_by_key
from .filtering import (
    _blocked_skill_keys,
    _has_malformed_skill_punctuation,
    _passes_phrase_quality,
)
from .normalization import _normalize_skill_name


def _content_tokens(name: str) -> list[str]:
    return re.findall(r"[a-z0-9+#.]+", name.lower())


def _damerau_levenshtein(left: str, right: str) -> int:
    """Damerau–Levenshtein distance (adjacent transpositions count as 1)."""
    if left == right:
        return 0
    len_l, len_r = len(left), len(right)
    if not len_l:
        return len_r
    if not len_r:
        return len_l
    prev_prev_row: list[int] = []
    prev_row = list(range(len_r + 1))
    for i, ch_l in enumerate(left, start=1):
        row = [i]
        for j, ch_r in enumerate(right, start=1):
            cost = 0 if ch_l == ch_r else 1
            best = min(
                prev_row[j] + 1,
                row[j - 1] + 1,
                prev_row[j - 1] + cost,
            )
            if (
                i > 1
                and j > 1
                and ch_l == right[j - 2]
                and left[i - 2] == ch_r
            ):
                best = min(best, prev_prev_row[j - 2] + 1)
            row.append(best)
        prev_prev_row = prev_row
        prev_row = row
    return prev_row[-1]


def _is_false_merge(candidate_key: str, target_key: str) -> bool:
    """Hard refuse: extra content token, distinct prefix/stem, hypernym-style."""
    if candidate_key == target_key:
        return False
    cand_tokens = _content_tokens(candidate_key)
    target_tokens = _content_tokens(target_key)
    cand_set = set(cand_tokens)
    target_set = set(target_tokens)

    # Longer multi-token with an extra content token must not collapse onto shorter.
    if (
        len(cand_tokens) > len(target_tokens) >= 1
        and target_set.issubset(cand_set)
        and cand_set != target_set
    ):
        return True
    if (
        len(target_tokens) > len(cand_tokens) >= 1
        and cand_set.issubset(target_set)
        and cand_set != target_set
    ):
        return True

    # Distinct prefix / stem pairs (e.g. javascript / java).
    return candidate_key.startswith(target_key) or target_key.startswith(
        candidate_key
    )


def _confident_near_form(candidate_key: str, target_key: str) -> bool:
    """True when deterministic Merge may remap candidate onto target."""
    if candidate_key == target_key:
        return True
    if _is_false_merge(candidate_key, target_key):
        return False
    cand_tokens = _content_tokens(candidate_key)
    target_tokens = _content_tokens(target_key)
    if len(cand_tokens) != 1 or len(target_tokens) != 1:
        return False
    left, right = cand_tokens[0], target_tokens[0]
    if abs(len(left) - len(right)) > 1:
        return False
    return _damerau_levenshtein(left, right) <= 1


def _build_targets(
    catalog: Sequence[str],
    same_job: Sequence[str],
) -> list[tuple[str, str]]:
    """Ordered (key, display) merge targets: catalog first, then same-job."""
    out: list[tuple[str, str]] = []
    seen: set[str] = set()
    for raw in list(catalog) + list(same_job):
        display = _normalize_skill_name(str(raw))
        if not display:
            continue
        key = display.lower()
        if key in seen:
            continue
        seen.add(key)
        out.append((key, display))
    return out


def _remember_same_job_target(
    targets: list[tuple[str, str]],
    display: str,
) -> None:
    """Grow Merge targets with an accepted same-job form (ADR-0014 S1)."""
    key = display.lower()
    if any(existing == key for existing, _ in targets):
        return
    targets.append((key, display))


def _alias_target_display(
    candidate_key: str,
    aliases: Mapping[str, str] | None,
    targets: list[tuple[str, str]],
) -> str | None:
    if not aliases:
        return None
    raw_target = aliases.get(candidate_key)
    if raw_target is None:
        # Allow callers to pass unnormalized alias keys.
        for alias_key, alias_target in aliases.items():
            if _normalize_skill_name(str(alias_key)).lower() == candidate_key:
                raw_target = alias_target
                break
    if raw_target is None:
        return None
    target_display = _normalize_skill_name(str(raw_target))
    if not target_display:
        return None
    target_key = target_display.lower()
    target_keys = {key for key, _ in targets}
    if target_key not in target_keys:
        return None
    for key, display in targets:
        if key == target_key:
            return display
    return target_display


def _try_merge(
    candidate_key: str,
    targets: list[tuple[str, str]],
    aliases: Mapping[str, str] | None,
) -> str | None:
    """Return display form when Merge is confident; else None (keep as new)."""
    alias_hit = _alias_target_display(candidate_key, aliases, targets)
    if alias_hit is not None:
        return alias_hit

    for target_key, target_display in targets:
        if candidate_key == target_key:
            return target_display
        if _confident_near_form(candidate_key, target_key):
            return target_display
    return None


def _passes_non_merged_filters(
    skill: str,
    profile: AppConfig | None,
    db_path: str,
) -> bool:
    """Blocked / malformed / toxicity for names that did not merge."""
    blocked = _blocked_skill_keys(profile)
    key = skill.lower()
    if key in blocked:
        return False
    if _has_malformed_skill_punctuation(skill):
        return False
    use_cloud = bool(db_path) and count_bad_ngrams(db_path) > 0
    if not use_cloud:
        return True
    threshold = resolve_toxicity_threshold(db_path, profile)
    score = toxicity_scores_by_key([skill], db_path).get(key, 0.0)
    return score < threshold


def map_post_extract_skills(
    candidates: list[str],
    *,
    catalog: Sequence[str] = (),
    same_job: Sequence[str] = (),
    aliases: Mapping[str, str] | None = None,
    profile: AppConfig | None = None,
    db_path: str = "",
) -> list[str]:
    """Hybrid post-extract remap (ADR-0014).

    quality-admit → deterministic Merge when confident → blocked / malformed /
    toxicity only on non-merged → accept truly new.
    """
    # Caller same_job seeds targets; earlier accepts in this pass also grow them
    # so near-forms can Merge onto a novel good form from the same extract.
    targets = _build_targets(catalog, same_job)
    accepted: list[str] = []
    seen: set[str] = set()

    for raw in candidates:
        normalized = _normalize_skill_name(str(raw))
        if not normalized:
            continue
        # 1. Phrase-quality / inadequate before Merge.
        if not _passes_phrase_quality(normalized):
            continue

        candidate_key = normalized.lower()
        # 2. Deterministic Merge when confident (alias / exact / near-form).
        merged_display = _try_merge(candidate_key, targets, aliases)
        if merged_display is not None:
            merge_key = merged_display.lower()
            if merge_key not in seen:
                seen.add(merge_key)
                accepted.append(merged_display)
                _remember_same_job_target(targets, merged_display)
            continue

        # 3. Blocked / malformed / toxicity only for non-merged names.
        if not _passes_non_merged_filters(normalized, profile, db_path):
            continue

        # 4. Accept truly new (becomes a same-job Merge target for later rows).
        if candidate_key not in seen:
            seen.add(candidate_key)
            accepted.append(normalized)
            _remember_same_job_target(targets, normalized)

    return accepted
