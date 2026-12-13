"""Always-on quality mine for Self-introduction letter accents (ADR-0006).

Omits letter intros, applied-for roles, standard letter endings, and contacts.
Also strips assistant / letter-to-employer chrome (English and multilingual
instruction-wrapping equivalents). Keeps experience, interests, and
characteristics. Distinct from ADR-0007 fit mine. Not a blanket employer scrub
of CV or approved prior Self-introduction.
"""

from __future__ import annotations

import re

# Clause boundaries that end an applied-for title (do not consume following prose).
_APPLYING_FOR_TITLE_BOUNDARY = (
    r"at|because|where|that|which|who|when|while|since|after|before|as|if|with|"
    r"and|but|or"
)
# Short title-token run: words that are not clause boundaries (no '.' — clause end).
_APPLYING_FOR_TITLE_TOKEN = rf"(?!(?:{_APPLYING_FOR_TITLE_BOUNDARY})\b)[A-Za-z][\w&/-]*"
_APPLYING_FOR_ROLE_SPAN = rf"{_APPLYING_FOR_TITLE_TOKEN}(?:\s+{_APPLYING_FOR_TITLE_TOKEN}){{0,5}}"


def _strip_letter_chrome_phrases(text: str) -> str:
    """Remove letter intro / applied-for / ending / placeholder phrases in place.

    Surgical chrome spans (not whole-sentence wipes) so flattened letters that
    mix person claims with chrome still keep experience/interests/characteristics.
    Applied-for roles strip a short title-token run that stops at clause
    boundaries (at/because/where/…) — not arbitrary following prose.
    """
    out = text or ""
    out = re.sub(r"\[.*?\]", " ", out)
    out = re.sub(r"(?i)\b\w*placeholder\w*\b", " ", out)
    out = re.sub(r"(?i)\bdear\b(?:\s+\w+){0,10}\s*,?", " ", out)
    # Surgical intro spans — do not delete leading person-claim text in the sentence.
    out = re.sub(
        r"(?i)\bi open every letter\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bi am writing (?:to|because)\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bi am excited to apply\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    # Applied-for role: short title run / generic head; stop at clause boundaries.
    out = re.sub(
        rf"(?i)\bi am(?:\s+\S+){{0,4}}\s+applying for\s+(?:{_APPLYING_FOR_ROLE_SPAN})"
        r"(?:\s*[.,;:])?",
        " ",
        out,
    )
    out = re.sub(
        rf"(?i)\bapplying for\s+(?:{_APPLYING_FOR_ROLE_SPAN})(?:\s*[.,;:])?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bthank you for your consideration\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bbest regards\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(r"(?i)^\s*(?:thanks|regards)\b[^.!?\n]*[.!]?", " ", out, flags=re.M)
    # Assistant chrome / letter-to-employer tone (ADR-0006 S4 sample symptoms),
    # including multilingual instruction/wrapping equivalents of the same class.
    out = re.sub(
        r"(?i)\bhere is your updated text\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bher er din opdaterede tekst\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bhier ist dein aktualisierter text\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bvoici votre texte mis à jour\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bfeel free to adjust\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bi look forward\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\bwell[- ]suited for this role\b[^.!?\n]*[.!]?",
        " ",
        out,
    )
    out = re.sub(
        r"(?i)\b(?:e-?mail|phone|tel|contact|call me at)\b[:\s]*\S*",
        " ",
        out,
    )
    # Orphan glue after mid-sentence chrome strip (incl. leftover clause heads).
    out = re.sub(r"[ \t]{2,}", " ", out)
    out = re.sub(r" +([.,;:])", r"\1", out)
    out = re.sub(r"(?i)\bi am\s*[.,;:](?=\s|$)", " ", out)
    out = re.sub(
        rf"(?i)(?:^|(?<=[.!?]\s)|(?<=\n))\s*"
        rf"(?:{_APPLYING_FOR_TITLE_BOUNDARY})\b\s*",
        " ",
        out,
    )
    return out


def _unit_is_residual_letter_chrome(unit: str) -> bool:
    """True when a unit is empty or still pure letter chrome after phrase strip."""
    text = (unit or "").strip()
    if not text:
        return True
    if re.fullmatch(r"(?i)(?:thanks|regards|dear)[,.]?", text):
        return True
    if re.search(r"(?i)\bapplying for\b", text):
        return True
    if re.search(r"(?i)\bopen every letter\b", text):
        return True
    if re.search(r"(?i)\bthank you for your consideration\b|\bbest regards\b", text):
        return True
    if re.search(r"(?i)\bhere is your updated text\b|\bfeel free to adjust\b", text):
        return True
    if re.search(
        r"(?i)\bher er din opdaterede tekst\b|"
        r"\bhier ist dein aktualisierter text\b|"
        r"\bvoici votre texte mis à jour\b",
        text,
    ):
        return True
    if re.search(r"(?i)\bi look forward\b|\bwell[- ]suited for this role\b", text):
        return True
    # Leftover "I am ." after stripping "well-suited for this role" mid-sentence.
    if re.fullmatch(r"(?i)i am\.?", text):
        return True
    return bool(re.search(r"\[.*?\]", text) or re.search(r"(?i)\bplaceholder\b", text))


def _quality_mine_person_claims(meta_cover: str) -> str:
    """Always-on quality mine: person claims from a non-empty meta-cover (ADR-0006 5.4).

    Omits letter intros, applied-for roles, standard letter endings, and contacts.
    Keeps experience, interests, and characteristics. Distinct from ADR-0007 fit mine.
    """
    # Lazy import avoids load cycle with letter-accents (which calls this mine).
    from spejder.workflows.bootstrap_blocks_letter_accents import _merge_units

    stripped = _strip_letter_chrome_phrases(meta_cover)
    kept: list[str] = []
    for unit in _merge_units(stripped):
        if _unit_is_residual_letter_chrome(unit):
            continue
        kept.append(unit)
    return "\n".join(kept).strip()
