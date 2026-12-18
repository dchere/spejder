"""Regex and phrase fallback for job skill extraction."""

import re
from typing import Optional

from spejder.config import AppConfig

from .constants import SKILL_CUE_PATTERN
from .filtering import _passes_phrase_quality
from .normalization import _normalize_skill_name
from .post_extract_map import map_post_extract_skills
from .short_token_gates import _short_token_evidence_ok


def _extract_skills_fallback(
    text: str, skill_patterns: list[tuple[str, str]]
) -> list[str]:
    source = " ".join((text or "").split())
    if not source:
        return []

    hits = []
    low = source.lower()
    for label, pattern in skill_patterns:
        m = re.search(pattern, low, flags=re.IGNORECASE)
        if not m:
            continue
        # Keep folded identity; gate ambiguous short tokens against original case.
        if not _short_token_evidence_ok(label, source):
            continue
        hits.append((m.start(), label))
    hits.sort(key=lambda x: x[0])

    ordered = []
    seen = set()
    for _, label in hits:
        key = label.lower()
        if key not in seen:
            seen.add(key)
            ordered.append(label)

    sentences = re.split(r"(?<=[.!?])\s+", source)
    phrase_candidates = []
    for sentence in sentences:
        if not sentence:
            continue
        if not SKILL_CUE_PATTERN.search(sentence):
            continue
        cleaned_sentence = re.sub(
            r"^.*?\b(?:requirements?|qualifications?)\b\s*:?",
            "",
            sentence,
            flags=re.IGNORECASE,
        )
        chunks = re.split(r",|\band\b|\bor\b", cleaned_sentence, flags=re.IGNORECASE)
        for chunk in chunks:
            chunk = _normalize_skill_name(chunk)
            if chunk and _passes_phrase_quality(chunk):
                phrase_candidates.append(chunk)

    for skill in phrase_candidates:
        key = skill.lower()
        if key in seen:
            continue
        if not _short_token_evidence_ok(skill, source):
            continue
        seen.add(key)
        ordered.append(skill)

    return ordered


def _filter_fallback_skills(
    skills: list[str],
    profile: Optional[AppConfig],
    db_path: str,
    known_keys: set[str],
) -> list[str]:
    # ADR-0014: Hybrid post-extract mapper (quality → Merge → non-merged filters).
    # same_job seeds known hits already in this extract; mapper also grows
    # targets from earlier accepts so near-forms can remap in-pass.
    catalog_forms = sorted(known_keys)
    same_job_forms = [
        skill
        for skill in skills
        if _normalize_skill_name(skill).lower() in known_keys
    ]
    return map_post_extract_skills(
        skills,
        catalog=catalog_forms,
        same_job=same_job_forms,
        profile=profile,
        db_path=db_path,
    )
