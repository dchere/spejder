"""ADR-0008 S3: Reflection context-window fit for Want / feedback / applied slices.

Hard-bound, trim, or drop lower-priority corpus (applied-position analysis and
feedback before Want) so prompt plus completion fit. Soft notes expose trim/drop.
Refuse with raise-n_ctx guidance when leftover still will not fit. Never invent
filler; never mutate profile. Reuses SI token helpers; does not call SI accent
fit or SI refuse.
"""

from __future__ import annotations

from collections.abc import Callable

from spejder.config import AppConfig
from spejder.workflows.bootstrap_blocks_si_context_fit import (
    approx_prompt_tokens,
    completion_budget,
    looks_like_context_overflow,
    prompt_fits_context,
)

# Re-export for prepare / tests that reach Reflection fit helpers via this module.
__all__ = [
    "approx_prompt_tokens",
    "completion_budget",
    "fit_reflection_corpus",
    "looks_like_context_overflow",
    "prompt_fits_context",
    "reflection_context_fit_refuse_message",
]


def reflection_context_fit_refuse_message(*, mode: str) -> str:
    """Decision 7 refuse — leftover still oversize; suggest raise/increase/enlarge n_ctx."""
    step = "Update" if mode == "update" else "Generate"
    detail = (
        "prepared input does not fit the model context window with room "
        "for completion after lower-priority Reflection slices were trimmed "
        "or dropped. Please raise or increase n_ctx (enlarge the model "
        "context size) in the profile settings"
    )
    return (
        f"Reflection {step} failed: {detail}. "
        "Saved Reflection is unchanged. Please try again or get help fixing."
    )


def hard_bound_items(items: list[str], max_tokens: int) -> list[str]:
    """Cap a corpus slice list to ``max_tokens`` whitespace tokens."""
    if max_tokens <= 0 or not items:
        return []
    n = len(items)
    per_cap = max(8, max_tokens // n)
    out: list[str] = []
    used = 0
    for item in items:
        words = (item or "").split()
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


def fit_reflection_corpus(
    *,
    want: list[str],
    feedback: list[str],
    applied: list[str],
    profile: AppConfig,
    mode: str,
    build_prompt: Callable[[list[str], list[str], list[str]], str],
    prepare_error: type[Exception],
) -> tuple[list[str], list[str], list[str], str]:
    """Return (want, feedback, applied, soft_note) that fit ``n_ctx``.

    Drops/trims applied and feedback before Want. Raises ``prepare_error`` with
    raise-n_ctx guidance when leftover still will not fit. Does not mutate
    ``profile``.
    """

    def _prompt(
        w: list[str],
        fb: list[str],
        ap: list[str],
    ) -> str:
        return build_prompt(w, fb, ap)

    working_want = list(want)
    working_fb = list(feedback)
    working_ap = list(applied)

    if prompt_fits_context(_prompt(working_want, working_fb, working_ap), profile):
        return working_want, working_fb, working_ap, ""

    soft_parts: list[str] = []
    want_alone_fits = prompt_fits_context(_prompt(working_want, [], []), profile)

    if not want_alone_fits:
        # Want alone already overflows — cannot keep a fitting leftover.
        raise prepare_error(reflection_context_fit_refuse_message(mode=mode))

    # Remaining budget after Want(+report scaffolding) for lower-priority slices.
    base_tokens = approx_prompt_tokens(_prompt(working_want, [], []))
    n_ctx = int(getattr(profile, "n_ctx", None) or 8192)
    available = max(0, n_ctx - completion_budget(profile) - base_tokens)
    # Keep lower-priority slices small relative to remaining room (balloon safety).
    tight_cap = max(16, available // 8) if available else 0

    if working_ap or working_fb:
        slices_present = int(bool(working_ap)) + int(bool(working_fb))
        per_slice = tight_cap // max(1, slices_present) if tight_cap else 0
        bound_labels: list[str] = []
        if working_ap:
            working_ap = hard_bound_items(working_ap, per_slice)
            bound_labels.append("Applied-position analysis")
        if working_fb:
            working_fb = hard_bound_items(working_fb, per_slice)
            bound_labels.append("feedback")
        if len(bound_labels) == 1:
            soft_parts.append(
                f"{bound_labels[0]} was hard-bounded for Reflection context fit"
            )
        elif bound_labels:
            soft_parts.append(
                "Applied-position analysis and feedback were hard-bounded "
                "for Reflection context fit"
            )

    if not prompt_fits_context(_prompt(working_want, working_fb, working_ap), profile):
        # Drop applied first, then feedback — Want stays when Want alone fits.
        if working_ap:
            working_ap = []
            soft_parts.append(
                "Applied-position analysis was dropped for Reflection context fit"
            )
        if working_fb and not prompt_fits_context(
            _prompt(working_want, working_fb, working_ap), profile
        ):
            working_fb = []
            soft_parts.append(
                "Feedback was dropped for Reflection context fit; "
                "continuing on Want"
            )

    if not prompt_fits_context(_prompt(working_want, working_fb, working_ap), profile):
        raise prepare_error(reflection_context_fit_refuse_message(mode=mode))

    soft_note = ". ".join(soft_parts)
    if soft_note and not soft_note.endswith("."):
        soft_note += "."
    return working_want, working_fb, working_ap, soft_note
