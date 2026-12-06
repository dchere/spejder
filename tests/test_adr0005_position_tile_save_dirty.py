"""ADR-0005 use-case tests: position-tile cover letter and manual description Save.

Integration / scenario tests only. Cover letter Save and manual-description Save
(Append to raw text) follow the same dirty/empty enable rules as ADR-0003 Portrait
Save. Missing production seams fail as AssertionError (not collection errors).
Does not reopen ADR-0003 Portrait / Reflection / voice Save.
"""

from __future__ import annotations

import re
import unittest

from spejder.managers.dashboard_cards import _build_job_cards


def _applied_item(**overrides):
    item = {
        "id": 42,
        "source": "Test",
        "company": "Acme",
        "title": "Engineer",
        "place": "",
        "work_type": "Unknown",
        "description": "",
        "skills": "",
        "position_link": "https://example.com/job",
        "relevance_score": 0.5,
        "category": "relevant",
        "viewed": 1,
        "applied": 1,
        "on_interview": 0,
        "interview_stopped": 0,
        "applied_at": "2024-05-10T14:30:00+00:00",
        "raw_text": "original listing",
        "cover_letter": "",
        "cover_letter_requested": 0,
        "hidden": 0,
    }
    item.update(overrides)
    return item


def _require_position_tile_save_api():
    """Load ADR-0005 tile Save session / save / chrome seams (AssertionError if missing).

    Expected contract (same tile holds both fields' baselines):
    - new_position_tile_save_session(*, cover_letter_baseline="", manual_description_baseline="")
    - position_tile_save(session, field, text) — successful Save; field is
      "cover_letter" or "manual_description"; updates that field's baseline to text
    - position_tile_save_chrome(session, *, cover_letter_textarea, manual_description_textarea)
      -> {
           "cover_letter": {"save_enabled": bool, "baseline": str},
           "manual_description": {"save_enabled": bool, "baseline": str},
         }
      Baselines come from the session (last saved/loaded), not from caller-supplied
      post-Save values.
    """
    from spejder.managers import dashboard_cards as dc

    new_session = getattr(dc, "new_position_tile_save_session", None)
    save = getattr(dc, "position_tile_save", None)
    chrome = getattr(dc, "position_tile_save_chrome", None)
    missing = [
        name
        for name, obj in (
            ("new_position_tile_save_session", new_session),
            ("position_tile_save", save),
            ("position_tile_save_chrome", chrome),
        )
        if obj is None
    ]
    if missing:
        raise AssertionError(
            "ADR-0005: dashboard_cards requires "
            + ", ".join(missing)
            + " (session baselines + save updates baseline + chrome reads baseline from session)"
        )
    return new_session, save, chrome


def _cover_letter_save_button_html(card_html: str) -> str:
    match = re.search(
        r"<button[^>]*class=\"[^\"]*cover-letter-btn[^\"]*\"[^>]*>\s*Save\s*</button>",
        card_html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0005: cover letter Save button missing on position tile")
    return match.group(0)


def _manual_description_save_button_html(card_html: str) -> str:
    match = re.search(
        r"<button[^>]*class=\"[^\"]*raw-append-btn[^\"]*\"[^>]*>.*?</button>",
        card_html,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if not match:
        raise AssertionError(
            "ADR-0005: manual description Save (Append to raw text) button missing"
        )
    return match.group(0)


def _button_is_disabled(button_html: str) -> bool:
    return bool(re.search(r"\bdisabled\b", button_html, flags=re.IGNORECASE))


class _Adr0005Case(unittest.TestCase):
    def setUp(self):
        self._api = None

    def api(self):
        if self._api is None:
            self._api = _require_position_tile_save_api()
        return self._api


# ---------------------------------------------------------------------------
# S1 — Cover letter Save on a position tile
# ---------------------------------------------------------------------------


class Adr0005S1CoverLetterSaveTest(_Adr0005Case):
    def test_adr0005_s1_success_dirty_enables_then_save_updates_baseline_disables(self):
        """ADR-0005 S1 Success: non-empty dirty → Save enabled; after Save → baseline=text, disabled."""
        new_session, save, chrome = self.api()
        loaded_baseline = "Committed cover letter"
        saved_text = "Edited cover letter draft"
        session = new_session(
            cover_letter_baseline=loaded_baseline,
            manual_description_baseline="",
        )

        before = chrome(
            session,
            cover_letter_textarea=saved_text,
            manual_description_textarea="",
        )
        self.assertTrue(
            before["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Success: cover letter Save enabled before persist "
            "when non-empty and differs from baseline",
        )

        # Successful Save must set the session cover-letter baseline to the saved text.
        save(session, "cover_letter", saved_text)

        after = chrome(
            session,
            cover_letter_textarea=saved_text,
            manual_description_textarea="",
        )
        self.assertEqual(
            after["cover_letter"]["baseline"],
            saved_text,
            msg="ADR-0005 S1 Success: after successful Save, the cover-letter baseline "
            "equals the saved text",
        )
        self.assertFalse(
            after["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Success: after successful Save, cover letter Save is disabled",
        )

    def test_adr0005_s1_failure_empty_or_equals_baseline_save_disabled(self):
        """ADR-0005 S1 Failure that matters: empty OR equals baseline → cover letter Save disabled."""
        baseline = "Committed cover letter"

        empty_html = _build_job_cards(
            [_applied_item(cover_letter="", cover_letter_requested=1)],
            card_panel="applied",
        )
        empty_btn = _cover_letter_save_button_html(empty_html)
        self.assertTrue(
            _button_is_disabled(empty_btn),
            msg="ADR-0005 S1 Failure: empty cover letter Save must be disabled in HTML",
        )

        saved_html = _build_job_cards(
            [_applied_item(cover_letter=baseline, cover_letter_requested=1)],
            card_panel="applied",
        )
        saved_btn = _cover_letter_save_button_html(saved_html)
        self.assertTrue(
            _button_is_disabled(saved_btn),
            msg="ADR-0005 S1 Failure: unchanged cover letter Save must be disabled in HTML",
        )

        new_session, _save, chrome = self.api()
        session = new_session(
            cover_letter_baseline=baseline,
            manual_description_baseline="",
        )
        empty = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea="",
        )
        self.assertFalse(
            empty["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Failure: empty cover letter → Save disabled",
        )
        clean = chrome(
            session,
            cover_letter_textarea=baseline,
            manual_description_textarea="",
        )
        self.assertFalse(
            clean["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Failure: equals baseline → Save disabled",
        )

    def test_adr0005_s1_second_try_after_save_edit_enables_again(self):
        """ADR-0005 S1 Second try: after successful Save, edit to different non-empty → Save enabled."""
        new_session, save, chrome = self.api()
        saved = "Saved cover letter v1"
        session = new_session(
            cover_letter_baseline="prior",
            manual_description_baseline="",
        )
        save(session, "cover_letter", saved)

        clean = chrome(
            session,
            cover_letter_textarea=saved,
            manual_description_textarea="",
        )
        self.assertFalse(
            clean["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Second try Given: post-Save clean state disables Save",
        )
        dirty = chrome(
            session,
            cover_letter_textarea="Saved cover letter v2",
            manual_description_textarea="",
        )
        self.assertTrue(
            dirty["cover_letter"]["save_enabled"],
            msg="ADR-0005 S1 Second try: after Save, different non-empty → Save enabled",
        )


# ---------------------------------------------------------------------------
# S2 — Manual description Save on a position tile
# ---------------------------------------------------------------------------


class Adr0005S2ManualDescriptionSaveTest(_Adr0005Case):
    def test_adr0005_s2_success_dirty_enables_then_save_updates_baseline_disables(self):
        """ADR-0005 S2 Success: non-empty dirty → Save enabled; after Save → baseline=text, disabled."""
        new_session, save, chrome = self.api()
        loaded_baseline = ""
        saved_text = "Full applied job description paste"
        session = new_session(
            cover_letter_baseline="",
            manual_description_baseline=loaded_baseline,
        )

        before = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea=saved_text,
        )
        self.assertTrue(
            before["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Success: manual description Save enabled before persist "
            "when non-empty and differs from baseline",
        )

        save(session, "manual_description", saved_text)

        after = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea=saved_text,
        )
        self.assertEqual(
            after["manual_description"]["baseline"],
            saved_text,
            msg="ADR-0005 S2 Success: after successful Save, the manual-description "
            "baseline equals the saved text",
        )
        self.assertFalse(
            after["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Success: after successful Save, manual description Save is disabled",
        )

    def test_adr0005_s2_failure_empty_or_equals_baseline_save_disabled(self):
        """ADR-0005 S2 Failure that matters: empty OR equals baseline → description Save disabled."""
        baseline = "Already saved description"

        html = _build_job_cards(
            [_applied_item(raw_text="listing without manual block")],
            card_panel="applied",
        )
        btn = _manual_description_save_button_html(html)
        self.assertTrue(
            _button_is_disabled(btn),
            msg="ADR-0005 S2 Failure: empty manual description Save must be disabled in HTML",
        )

        new_session, _save, chrome = self.api()
        session = new_session(
            cover_letter_baseline="",
            manual_description_baseline=baseline,
        )
        empty = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea="",
        )
        self.assertFalse(
            empty["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Failure: empty manual description → Save disabled",
        )
        clean = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea=baseline,
        )
        self.assertFalse(
            clean["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Failure: equals baseline → Save disabled",
        )

    def test_adr0005_s2_second_try_after_save_edit_enables_again(self):
        """ADR-0005 S2 Second try: after successful Save, edit again → Save enabled."""
        new_session, save, chrome = self.api()
        saved = "Description v1"
        session = new_session(
            cover_letter_baseline="",
            manual_description_baseline="prior",
        )
        save(session, "manual_description", saved)

        clean = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea=saved,
        )
        self.assertFalse(
            clean["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Second try Given: post-Save clean state disables Save",
        )
        dirty = chrome(
            session,
            cover_letter_textarea="",
            manual_description_textarea="Description v2",
        )
        self.assertTrue(
            dirty["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Second try: after Save, different non-empty → Save enabled",
        )

    def test_adr0005_s2_conflict_cover_dirty_description_clean(self):
        """ADR-0005 S2 Conflict: cover letter dirty → Save on; description clean → Save off."""
        new_session, _save, chrome = self.api()
        # Same tile: cover dirty (non-empty ≠ baseline); description equals baseline.
        session = new_session(
            cover_letter_baseline="Old letter",
            manual_description_baseline="Stable description",
        )
        state = chrome(
            session,
            cover_letter_textarea="Dirty non-empty letter",
            manual_description_textarea="Stable description",
        )
        self.assertTrue(
            state["cover_letter"]["save_enabled"],
            msg="ADR-0005 S2 Conflict: cover letter Save is enabled",
        )
        self.assertFalse(
            state["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Conflict: manual description Save is disabled",
        )
        # Coupling would fail: both flags asserted from one same-tile chrome result.
        self.assertNotEqual(
            state["cover_letter"]["save_enabled"],
            state["manual_description"]["save_enabled"],
            msg="ADR-0005 S2 Conflict: cover and description Save must differ on the same tile",
        )


if __name__ == "__main__":
    unittest.main()
