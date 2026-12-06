"""Soft scrub for Self-introduction letter accents and Copy safety (ADR-0006).

Contact/employer hygiene only: minimum token length; no role-fragment /
applying-for hole patterns; short function words survive; no mid-word holes.
"""

from __future__ import annotations

import re

_SOFT_SCRUB_MIN_TOKEN_LEN = 5


def _extract_letter_strip_tokens(letter: str, *, company: str = "", title: str = "") -> set[str]:
    """Contact and employer-name tokens for soft scrub (not roles / titles).

    Soft scrub is hygiene only (ADR-0006): contacts + employer names. Role /
    applying-for fragments are quality-mine's job — extracting them here would
    punch mid-word holes (e.g. Lead → leadership) or strip roles from meta-cover.
    """
    del title  # roles/titles are not soft-scrub tokens
    tokens: set[str] = set()
    text = letter or ""
    if company.strip():
        tokens.add(company.strip())
    for email in re.findall(r"\b[\w.+-]+@[\w.-]+\.\w+\b", text):
        tokens.add(email)
    for match in re.finditer(
        r"(?i)(?:hiring\s+manager\s+at|dear\s[^,\n]*\bat)\s+([A-Za-z][\w.&-]*)",
        text,
    ):
        tokens.add(match.group(1))
    for match in re.finditer(
        r"(?i)(?:applying\s+for\s+\S+\s+at)\s+([A-Za-z][\w.&-]*)",
        text,
    ):
        # Employer after "applying for <role> at <employer>" — not the role fragment.
        tokens.add(match.group(1))
    return {t for t in tokens if t and len(t) >= _SOFT_SCRUB_MIN_TOKEN_LEN}


def _word_bound_scrub_token(text: str, token: str) -> str:
    """Strip ``token`` only at word boundaries (no mid-word holes in unrelated words)."""
    if not token or len(token) < _SOFT_SCRUB_MIN_TOKEN_LEN:
        return text
    return re.sub(rf"(?i)\b{re.escape(token)}\b", " ", text)


def _soft_scrub_contacts_employer(text: str, strip_tokens: set[str]) -> str:
    """Minimal soft scrub: contacts and employer names only (ADR-0006 Decision 5.3).

    No role-fragment / applying-for hole patterns. Min token length applied via
    ``_word_bound_scrub_token``. Same class runs on meta-cover and after the
    Self-introduction draft for Copy safety.
    """
    out = text or ""
    out = re.sub(r"\b[\w.+-]+@[\w.-]+\.\w+\b", " ", out)
    out = re.sub(
        r"\b(e-?mail|phone|tel|contact|call me at)\b[:\s]*\S*",
        " ",
        out,
        flags=re.IGNORECASE,
    )
    # Raw-letter body marker (not person-claim content).
    out = re.sub(r"\bRAW_LETTER\w*\b", " ", out, flags=re.IGNORECASE)
    for token in sorted(strip_tokens, key=len, reverse=True):
        out = _word_bound_scrub_token(out, token)
    out = re.sub(r"[ \t]+", " ", out)
    out = re.sub(r"\n{3,}", "\n\n", out)
    lines: list[str] = []
    for line in out.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if not re.search(r"[\wÀ-ÖØ-öø-ÿ]", stripped, flags=re.UNICODE):
            continue
        lines.append(stripped)
    return "\n".join(lines).strip()


def _scrub_meta_cover(text: str, strip_tokens: set[str]) -> str:
    """Soft-scrub synthesized meta-cover (contacts/employer hygiene only)."""
    return _soft_scrub_contacts_employer(text, strip_tokens)


def _scrub_self_introduction_draft(draft: str, strip_tokens: set[str]) -> str:
    """Same soft-scrub class after SI draft for Copy safety (contacts/employer only)."""
    return _soft_scrub_contacts_employer(draft, strip_tokens)
