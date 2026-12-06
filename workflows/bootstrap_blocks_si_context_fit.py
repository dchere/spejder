"""ADR-0007 S2: Self-introduction context-window fit for letter accents.

Hard-bound the accent feed before the final write; mine when large; drop if
still oversize. Never trim CV/Have. Refuse with matched cues when remaining
input still will not fit. Soft notes expose hard-bound/mine/drop for UI/tests.
"""

from __future__ import annotations

from collections.abc import Callable

from spejder.config import AppConfig

# Accent feed larger than this (whitespace tokens) counts as "large" → mine.
_LARGE_ACCENT_TOKENS = 200


def approx_prompt_tokens(text: str) -> int:
    """Whitespace token count — same coarse stand-in the S2 tests use."""
    return max(1, len((text or "").split()))


def completion_budget(profile: AppConfig) -> int:
    return max(256, int(getattr(profile, "portrait_max_tokens", None) or 1200))


def prompt_fits_context(prompt: str, profile: AppConfig) -> bool:
    n_ctx = int(getattr(profile, "n_ctx", None) or 8192)
    return approx_prompt_tokens(prompt) + completion_budget(profile) <= n_ctx


def _accent_tokens(accents: list[str]) -> int:
    if not accents:
        return 0
    return len(" ".join(accents).split())


def _accents_are_large(accents: list[str]) -> bool:
    return _accent_tokens(accents) >= _LARGE_ACCENT_TOKENS


def hard_bound_accents(accents: list[str], max_tokens: int) -> list[str]:
    """Cap accent feed to ``max_tokens`` whitespace tokens (per-letter then total)."""
    if max_tokens <= 0 or not accents:
        return []
    n = len(accents)
    per_cap = max(8, max_tokens // n)
    out: list[str] = []
    used = 0
    for accent in accents:
        words = (accent or "").split()
        chunk = words[:per_cap]
        room = max_tokens - used
        if room <= 0:
            break
        if len(chunk) > room:
            chunk = chunk[:room]
        if chunk:
            out.append(" ".join(chunk))
            used += len(chunk)
    return out


def mine_accents(accents: list[str]) -> list[str]:
    """Compress accents into a short claim list (person themes, not near-full bodies)."""
    claims: list[str] = []
    for accent in accents:
        words = (accent or "").split()
        if not words:
            continue
        # Prefer the early person-claim words before balloon filler.
        claims.append(" ".join(words[:12]))
    return claims


def context_fit_refuse_message(*, cv_text: str, mode: str) -> str:
    """Decision 6 matched cues — same text before the model call or after overflow."""
    step = "Update" if mode == "update" else "Generate"
    if not (cv_text or "").strip():
        detail = (
            "prepared input does not fit the model context window with room "
            "for completion after accents were dropped or bounded to zero. "
            "Reduce letter history used for accents and/or raise n_ctx in "
            "the profile settings"
        )
    else:
        detail = (
            "prepared input does not fit the model context window with room "
            "for completion after accents were dropped or bounded to zero. "
            "Shorten the CV (and optionally raise n_ctx in the profile settings)"
        )
    return (
        f"Self-introduction {step} failed: {detail}. "
        "Saved Self-introduction is unchanged. Please try again or get help fixing."
    )


def looks_like_context_overflow(exc: BaseException) -> bool:
    """True when the failure is a model/context-window overflow (not a generic LLM error)."""
    text = f"{type(exc).__name__} {exc}".lower()
    needles = (
        "context window",
        "context length",
        "context size",
        "n_ctx",
        "exceeds context",
        "exceeded context",
        "too many tokens",
        "prompt is too long",
        "prompt too long",
        "maximum context",
        "max context",
        "context overflow",
        "out of context",
    )
    if any(n in text for n in needles):
        return True
    # Avoid bare "token limit" overmatch (e.g. max_tokens config); require context cue.
    return "token limit" in text and (
        "context" in text or "prompt" in text or "n_ctx" in text
    )


def fit_self_introduction_accents(
    *,
    accents: list[str],
    prior: str,
    cv_text: str,
    have: list[str],
    preserve: bool,
    profile: AppConfig,
    mode: str,
    build_prompt: Callable[..., str],
    prepare_error: type[Exception],
) -> tuple[list[str], str]:
    """Return (accents_for_write, soft_note).

    Raises ``prepare_error`` when remaining CV+Have(+prior) still will not fit.
    Does not mutate ``profile``.
    """

    def _prompt(acc: list[str]) -> str:
        return build_prompt(
            prior=prior,
            cv_text=cv_text,
            have=have,
            accents=acc,
            preserve=preserve,
        )

    if prompt_fits_context(_prompt(accents), profile):
        return list(accents), ""

    soft_parts: list[str] = []
    working = list(accents)
    was_large = _accents_are_large(working)

    if working:
        base_tokens = approx_prompt_tokens(_prompt([]))
        n_ctx = int(getattr(profile, "n_ctx", None) or 8192)
        available = max(0, n_ctx - completion_budget(profile) - base_tokens)
        # Leave a little headroom; hard-bound to at most half of remaining if large.
        bound_cap = max(16, available // 2) if was_large else max(16, available)
        working = hard_bound_accents(working, bound_cap)
        soft_parts.append(
            "Letter accents were hard-bounded before the final write for context fit"
        )
        if was_large:
            working = mine_accents(working)
            soft_parts.append("Accent feed was mined into a short claim list")
        if not prompt_fits_context(_prompt(working), profile):
            working = []
            soft_parts.append(
                "Accents were dropped for context fit; continuing on CV and Have"
            )

    if not prompt_fits_context(_prompt(working), profile):
        raise prepare_error(context_fit_refuse_message(cv_text=cv_text, mode=mode))

    soft_note = ". ".join(soft_parts)
    if soft_note and not soft_note.endswith("."):
        soft_note += "."
    return working, soft_note
