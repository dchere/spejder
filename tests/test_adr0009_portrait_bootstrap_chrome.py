"""ADR-0009 use-case tests: Portrait bootstrap chrome order, Update-gate hint, shared status.

Integration / scenario tests only. Extends Portrait-page card stack chrome from
ADR-0006 S1 (superseded). Production seams via dashboard HTML render and
`spejder.workflows.bootstrap_blocks`. Missing seams fail as AssertionError.
"""

from __future__ import annotations

import importlib
import os
import re
import tempfile
import unittest
from datetime import date

from spejder.config import AppConfig
from spejder.managers.dashboard_manager import _render_html_dashboard

SI_BLOCK = "portrait"
UPDATE_HINT = "Generate once first."
BUTTON_ORDER = ("Generate", "Update", "Save", "Copy")


def _bootstrap():
    try:
        return importlib.import_module("spejder.workflows.bootstrap_blocks")
    except ImportError as exc:
        raise AssertionError(
            "ADR-0009: missing spejder.workflows.bootstrap_blocks"
        ) from exc


def _require(bp, name: str):
    obj = getattr(bp, name, None)
    if obj is None:
        raise AssertionError(f"ADR-0009: bootstrap_blocks.{name} is required")
    return obj


def _profile_with_langs(*langs: str, portrait_path: str = "") -> AppConfig:
    kwargs: dict = {
        "user_skills": ["python"],
        "missing_skills_suggestions": ["docker"],
        "default_cv_path": "",
        "default_portrait_path": portrait_path or "./portrait.txt",
        "language_checker_engine": "fasttext",
        "language_checker_model_path": "/fake/lid.176.ftz",
        "language_checker_threshold": 0.8,
        "language_checker_min_letters": 4,
    }
    padded = list(langs) + ["", "", ""]
    for i in range(1, 4):
        lang = (padded[i - 1] or "").strip()
        kwargs[f"language_translation_source_{i}"] = lang
        kwargs[f"language_translation_model_{i}"] = f"/fake/opus-{lang}" if lang else ""
    return AppConfig(**kwargs)


def _write(path: str, text: str) -> None:
    directory = os.path.dirname(os.path.abspath(path))
    if directory:
        os.makedirs(directory, exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        handle.write(text)


def _render_portrait_page(tmpdir: str, profile: AppConfig) -> str:
    out_html = os.path.join(tmpdir, "dashboard.html")
    _render_html_dashboard(
        [],
        [],
        [],
        out_html,
        "Test dashboard",
        runtime_profile=profile,
        db_path=os.path.join(tmpdir, "jobs.db"),
    )
    with open(out_html, encoding="utf-8") as handle:
        return handle.read()


def _portrait_panel(html: str) -> str:
    return html[html.index('id="panel-portrait"') :]


def _card_articles(panel: str) -> list[tuple[str, str]]:
    """Return (data-block id, article html) for each portrait card."""
    pattern = re.compile(
        r'<article\b[^>]*\bclass="[^"]*\bportrait-card\b[^"]*"[^>]*>(.*?)</article>',
        re.I | re.DOTALL,
    )
    cards: list[tuple[str, str]] = []
    for match in pattern.finditer(panel):
        article = match.group(0)
        block = re.search(r'data-block=["\']([^"\']+)["\']', article, flags=re.I)
        if not block:
            raise AssertionError("ADR-0009: portrait-card missing data-block")
        cards.append((block.group(1), article))
    return cards


def _toolbar_html(article: str) -> str:
    match = re.search(
        r'<div\b[^>]*\bclass="[^"]*\bportrait-toolbar\b[^"]*"[^>]*>(.*?)</div>',
        article,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0009: portrait-toolbar missing on card")
    return match.group(1)


def _toolbar_button_labels(toolbar: str) -> list[str]:
    return re.findall(
        r"<button\b[^>]*>\s*(Generate|Update|Save|Copy)\s*</button>",
        toolbar,
        flags=re.I,
    )


def _elements_between_four_buttons(toolbar: str) -> list[str]:
    """Markup fragments that sit between the four chrome buttons (not after Copy)."""
    buttons = list(
        re.finditer(
            r"<button\b[^>]*>\s*(?:Generate|Update|Save|Copy)\s*</button>",
            toolbar,
            flags=re.I,
        )
    )
    if len(buttons) < 4:
        return ["__missing_buttons__"]
    between: list[str] = []
    for left, right in zip(buttons[:3], buttons[1:4]):
        chunk = toolbar[left.end() : right.start()].strip()
        if chunk:
            between.append(chunk)
    return between


def _status_after_copy(toolbar: str) -> bool:
    copy = re.search(
        r"<button\b[^>]*>\s*Copy\s*</button>",
        toolbar,
        flags=re.I,
    )
    if not copy:
        return False
    after = toolbar[copy.end() :]
    return bool(
        re.search(
            r'class="[^"]*\b(?:portrait-status|block-status)\b[^"]*"',
            after,
            flags=re.I,
        )
    )


def _status_element_after_copy(toolbar: str) -> str:
    """Return the shared status element markup that sits after Copy."""
    copy = re.search(
        r"<button\b[^>]*>\s*Copy\s*</button>",
        toolbar,
        flags=re.I,
    )
    if not copy:
        raise AssertionError("ADR-0009: Copy button missing in toolbar")
    after = toolbar[copy.end() :]
    match = re.search(
        r'<span\b[^>]*\bclass="[^"]*\b(?:portrait-status|block-status)\b[^"]*"[^>]*>.*?</span>',
        after,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0009: shared status area missing after Copy")
    return match.group(0)


def _toolbar_before_copy(toolbar: str) -> str:
    copy = re.search(
        r"<button\b[^>]*>\s*Copy\s*</button>",
        toolbar,
        flags=re.I,
    )
    if not copy:
        raise AssertionError("ADR-0009: Copy button missing in toolbar")
    return toolbar[: copy.start()]


def _assert_status_text_only_after_copy(
    test: unittest.TestCase,
    html: str,
    toolbar: str,
    msg: str,
) -> None:
    """Then: busy/error status text appears only in the shared area after Copy.

    Fails when that text is never written into the after-Copy status area, or when
    the same status chrome appears elsewhere in the button row (before/between the
    four controls).
    """
    status_el = _status_element_after_copy(toolbar)
    before_copy = _toolbar_before_copy(toolbar)
    test.assertNotRegex(
        before_copy,
        r'class="[^"]*\b(?:portrait-status|block-status)\b',
        msg=f"{msg}: status area must not appear before Copy in the button row",
    )
    for chunk in _elements_between_four_buttons(toolbar):
        test.assertNotRegex(
            chunk,
            r'class="[^"]*\b(?:portrait-status|block-status)\b',
            msg=f"{msg}: status area must not sit between Generate/Update/Save/Copy",
        )

    action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
    status_fn = _extract_js_function_body(html, "_blockStatus")
    # Shared status node after Copy is what _blockStatus must resolve to.
    test.assertRegex(
        status_fn,
        r"querySelector\(\s*[`'\"]\.block-status[`'\"]\s*\)",
        msg=f"{msg}: _blockStatus must target the shared after-Copy status element",
    )
    # Busy chrome text must be written into that status (not missing / not elsewhere).
    test.assertRegex(
        action_js,
        r"status\.textContent\s*=\s*(?:action\s*===\s*['\"]save['\"]\s*\?\s*['\"]Saving[^'\"]*['\"]\s*:\s*['\"]Generating[^'\"]*['\"]|['\"]Generating[^'\"]*['\"])",
        msg=f"{msg}: busy status text must appear in the shared status after Copy",
    )
    # Error chrome: catch path must put the error message into status (not clear+alert only).
    catch_match = re.search(r"catch\s*\(\s*(\w+)\s*\)\s*\{", action_js)
    test.assertIsNotNone(catch_match, msg=f"{msg}: expected catch path for error chrome")
    catch_start = catch_match.end() - 1
    depth = 0
    catch_body = ""
    for i, ch in enumerate(action_js[catch_start:], start=catch_start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                catch_body = action_js[catch_start + 1 : i]
                break
    err_name = catch_match.group(1)
    test.assertRegex(
        catch_body,
        rf"status\.textContent\s*=\s*(?!['\"]\s*['\"])[^;]*{re.escape(err_name)}\.message",
        msg=f"{msg}: error status text must appear in the shared status after Copy",
    )
    # Busy/error strings must not be planted as ordinary text before Copy.
    for marker in ("Generating…", "Generating...", "Saving…", "Saving..."):
        test.assertNotIn(
            marker,
            before_copy,
            msg=f"{msg}: status text {marker!r} must not appear elsewhere in the button row",
        )
    # The after-Copy status element is the only allowed home for that chrome text.
    test.assertIn(
        "block-status",
        status_el,
        msg=f"{msg}: shared status area after Copy is required for status text",
    )


def _ordinary_row_text_before_status(toolbar: str) -> str:
    """Visible ordinary text in the button row before the shared status area."""
    status = re.search(
        r'<span\b[^>]*\bclass="[^"]*\b(?:portrait-status|block-status)\b[^"]*"[^>]*>',
        toolbar,
        flags=re.I,
    )
    ahead = toolbar[: status.start()] if status else toolbar
    # Drop button tags; keep other element bodies (e.g. hint spans).
    without_buttons = re.sub(
        r"<button\b[^>]*>.*?</button>",
        " ",
        ahead,
        flags=re.I | re.DOTALL,
    )
    texts = re.findall(r">\s*([^<>]+?)\s*<", without_buttons)
    return " ".join(t.strip() for t in texts if t.strip())


def _update_button_tag(toolbar: str) -> str:
    match = re.search(
        r"<button\b[^>]*\bbtn-block-update\b[^>]*>.*?</button>"
        r"|<button\b[^>]*>\s*Update\s*</button>",
        toolbar,
        flags=re.I | re.DOTALL,
    )
    if not match:
        raise AssertionError("ADR-0009: Update button missing in toolbar")
    # Prefer opening tag attributes only.
    open_tag = re.match(r"<button\b[^>]*>", match.group(0), flags=re.I)
    return open_tag.group(0) if open_tag else match.group(0)


def _hint_on_update_control(update_tag: str, toolbar: str) -> bool:
    """True when UPDATE_HINT is title/tooltip/aria on Update (or aria-describedby target)."""
    attrs = update_tag
    for attr in ("title", "aria-label", "aria-description", "aria-describedby"):
        match = re.search(
            rf'\b{attr}=["\']([^"\']*)["\']',
            attrs,
            flags=re.I,
        )
        if not match:
            continue
        value = match.group(1)
        if attr.lower() == "aria-describedby":
            for ref_id in value.split():
                desc = re.search(
                    rf'id=["\']{re.escape(ref_id)}["\'][^>]*>(.*?)</',
                    toolbar,
                    flags=re.I | re.DOTALL,
                )
                if desc and UPDATE_HINT in desc.group(1):
                    return True
            continue
        if UPDATE_HINT in value:
            return True
    return False


def _extract_js_function_body(text: str, name: str) -> str:
    pattern = re.compile(
        rf"(?:async\s+)?function\s+{re.escape(name)}\s*\([^)]*\)\s*\{{",
        re.MULTILINE,
    )
    match = pattern.search(text)
    if not match:
        raise AssertionError(f"ADR-0009: function {name!r} not found in dashboard HTML")
    start = match.end() - 1
    depth = 0
    for i, ch in enumerate(text[start:], start=start):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start + 1 : i]
    raise AssertionError(f"ADR-0009: unbalanced braces for {name!r}")


def _assert_ltr_generate_update_save_copy(test: unittest.TestCase, toolbar: str, msg: str) -> None:
    labels = _toolbar_button_labels(toolbar)
    test.assertEqual(
        [lab.lower() for lab in labels],
        [name.lower() for name in BUTTON_ORDER],
        msg=msg,
    )
    test.assertEqual(
        _elements_between_four_buttons(toolbar),
        [],
        msg=f"{msg}: no status/hint text between Generate, Update, Save, Copy",
    )


def _assert_js_prepare_in_flight_disables_generate_and_update(
    test: unittest.TestCase, html: str, msg: str
) -> None:
    """Then (ADR-0009 S2 / ADR-0010 busy): prepare in flight → both Generate and Update disabled; no alert."""
    action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
    test.assertRegex(
        action_js,
        r"prepareInFlight",
        msg=f"{msg}: prepare-in-flight busy lock required (same as ADR-0010)",
    )
    gen_disabled = re.search(
        r"(?:querySelector\([^)]*btn-block-generate[^)]*\)|btn-block-generate)"
        r"[\s\S]{0,160}?\.disabled\s*=\s*true",
        action_js,
        flags=re.I,
    )
    upd_disabled = re.search(
        r"(?:querySelector\([^)]*btn-block-update[^)]*\)|btn-block-update)"
        r"[\s\S]{0,160}?\.disabled\s*=\s*true",
        action_js,
        flags=re.I,
    )
    both_via_shared = re.search(
        r"(?:\[|\()\s*[`'\"]\.btn-block-generate[`'\"]\s*,\s*[`'\"]\.btn-block-update[`'\"]"
        r"|[`'\"]\.btn-block-update[`'\"]\s*,\s*[`'\"]\.btn-block-generate[`'\"]",
        action_js,
        flags=re.I,
    ) and re.search(r"\.disabled\s*=\s*true", action_js)
    test.assertTrue(
        bool((gen_disabled and upd_disabled) or both_via_shared),
        msg=(
            f"{msg}: while prepare is in flight, both Generate and Update must be "
            "disabled (same busy lock as ADR-0010)"
        ),
    )
    early = re.search(r"prepareInFlight[\s\S]{0,240}?return\s*;", action_js)
    test.assertIsNotNone(
        early,
        msg=f"{msg}: prepare-in-flight must block a second Generate/Update start",
    )
    test.assertNotIn(
        "alert(",
        early.group(0),
        msg=f"{msg}: no blocking alert is required",
    )


class _Adr0009Case(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.tmpdir = self._tmpdir.name
        self.portrait_path = os.path.join(self.tmpdir, "portrait.txt")

    def tearDown(self):
        self._tmpdir.cleanup()

    def _profile(self, *langs: str) -> AppConfig:
        return _profile_with_langs(*langs, portrait_path=self.portrait_path)


# ---------------------------------------------------------------------------
# S1 — Flat card stack: Generate · Update · Save · Copy; shared status after Copy
# ---------------------------------------------------------------------------


class Adr0009S1CardStackTest(_Adr0009Case):
    def test_adr0009_s1_success_generate_update_save_copy_stack(self):
        """ADR-0009 S1 Success: SI/Reflection/EN+L cards; Generate→Update→Save→Copy; no status between."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        self.assertRegex(
            panel,
            r"(?i)Self[- ]?introduction",
            msg="ADR-0009 S1 Success: card titled Self-introduction",
        )
        self.assertNotRegex(
            panel,
            r"(?i)Who\s+I\s+am\s*\(\s*Portrait\s*\)",
            msg="ADR-0009 S1 Success: former Portrait / who-I-am label must not remain",
        )
        self.assertRegex(panel, r"(?i)>?\s*Reflection\s*<")
        self.assertNotRegex(
            panel,
            r'(?i)data-block=["\']voice:(?:portrait|reflection)["\']',
            msg="ADR-0009 S1 Success: SI/Reflection must not be voice-language blocks",
        )
        self.assertRegex(
            panel,
            r'(?i)data-block=["\']voice:en["\']|Voice\s*\(?\s*English',
        )
        self.assertRegex(
            panel,
            r'(?i)data-block=["\']voice:da["\']|Voice\s*\(?\s*da|Danish',
        )
        cards = _card_articles(panel)
        self.assertGreaterEqual(len(cards), 4, msg="ADR-0009 S1 Success: expected ≥4 cards")
        for block_id, article in cards:
            toolbar = _toolbar_html(article)
            _assert_ltr_generate_update_save_copy(
                self,
                toolbar,
                msg=(
                    f"ADR-0009 S1 Success: {block_id} button row must be "
                    "Generate, then Update, then Save, then Copy with no status between"
                ),
            )

    def test_adr0009_s1_empty_no_empty_slot_skeleton(self):
        """ADR-0009 S1 Empty: three slots, two non-empty → EN + those two only."""
        profile = self._profile("da", "uk", "")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        voice_blocks = re.findall(r'data-block=["\']voice:([^"\']+)["\']', panel, flags=re.I)
        self.assertEqual(
            sorted(voice_blocks),
            ["da", "en", "uk"],
            msg="ADR-0009 S1 Empty: voice cards = EN + two non-empty optionals only",
        )

    def test_adr0009_s1_conflict_three_optionals_no_hard_cap(self):
        """ADR-0009 S1 Conflict: three non-empty optionals → EN + all three (no 2-cap)."""
        profile = self._profile("da", "uk", "fr")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        voice_blocks = re.findall(r'data-block=["\']voice:([^"\']+)["\']', panel, flags=re.I)
        self.assertEqual(
            sorted(voice_blocks),
            ["da", "en", "fr", "uk"],
            msg="ADR-0009 S1 Conflict: no artificial hard cap of two optionals",
        )

    def test_adr0009_s1_conflict_si_clean_reflection_dirty_copy(self):
        """ADR-0009 S1 Conflict: clean SI Save disabled; dirty Reflection Save enabled; Copy=textarea."""
        profile = self._profile("da")
        _write(self.portrait_path, "Committed self-introduction")
        bp = _bootstrap()
        chrome_state = _require(bp, "chrome_state")
        bp.save_block_text("reflection", profile, "Committed reflection")
        si = chrome_state(SI_BLOCK, profile, textarea="Committed self-introduction")
        ref = chrome_state(
            "reflection",
            profile,
            textarea="Edited reflection draft",
        )
        self.assertFalse(si["save_enabled"])
        self.assertTrue(ref["save_enabled"])
        self.assertEqual(si["copy_text"], "Committed self-introduction")
        self.assertEqual(ref["copy_text"], "Edited reflection draft")

    def test_adr0009_s1_conflict_si_clean_voice_dirty_copy(self):
        """ADR-0009 S1 Conflict: clean SI Save disabled; dirty voice L Save enabled; Copy=textarea."""
        profile = self._profile("da")
        _write(self.portrait_path, "Committed self-introduction")
        bp = _bootstrap()
        chrome_state = _require(bp, "chrome_state")
        bp.save_block_text("voice:da", profile, "Committed Danish voice")
        si = chrome_state(SI_BLOCK, profile, textarea="Committed self-introduction")
        voice = chrome_state(
            "voice:da",
            profile,
            textarea="Edited Danish voice draft",
        )
        self.assertFalse(si["save_enabled"])
        self.assertTrue(voice["save_enabled"])
        self.assertEqual(si["copy_text"], "Committed self-introduction")
        self.assertEqual(voice["copy_text"], "Edited Danish voice draft")

    def test_adr0009_s1_failure_empty_si_save_disabled(self):
        """ADR-0009 S1 Failure: empty Self-introduction textarea → Save disabled."""
        profile = self._profile("da")
        bp = _bootstrap()
        chrome = _require(bp, "chrome_state")(SI_BLOCK, profile, textarea="")
        self.assertFalse(chrome["save_enabled"])

    def test_adr0009_s1_failure_busy_error_status_only_after_copy(self):
        """ADR-0009 S1 Failure: busy/error only after Copy; Generate→Update→Save→Copy consecutive."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        for block_id, article in _card_articles(panel):
            toolbar = _toolbar_html(article)
            _assert_ltr_generate_update_save_copy(
                self,
                toolbar,
                msg=(
                    f"ADR-0009 S1 Failure: {block_id} must keep Generate, Update, Save, "
                    "Copy consecutive with no status between when status is showing"
                ),
            )
            self.assertTrue(
                _status_after_copy(toolbar),
                msg=f"ADR-0009 S1 Failure: {block_id} shared status must sit after Copy",
            )
        action_js = _extract_js_function_body(html, "_bootstrapBlockAction")
        self.assertRegex(
            action_js,
            r"status\.textContent\s*=\s*(?:action\s*===\s*['\"]save['\"]\s*\?\s*['\"]Saving|['\"]Generating)",
            msg="ADR-0009 S1 Failure: busy chrome must write into the shared status after Copy",
        )
        # Error chrome for the block must land in that same status area (not only alert).
        self.assertRegex(
            action_js,
            r"status\.textContent\s*=\s*.*(?:err\.message|data\.error|error)",
            msg=(
                "ADR-0009 S1 Failure: error text must appear in the shared status "
                "area after Copy"
            ),
        )


# ---------------------------------------------------------------------------
# S2 — Update-gate hint on disabled Update only
# ---------------------------------------------------------------------------


class Adr0009S2UpdateGateHintTest(_Adr0009Case):
    def test_adr0009_s2_empty_gate_hint_on_update_only_not_row_text(self):
        """ADR-0009 S2 Empty: no last-generated → Update disabled; hint on Update only; Generate available."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        # Exercise SI, Reflection, and a voice card (same chrome).
        for block_id in (SI_BLOCK, "reflection", "voice:en"):
            article = next(a for bid, a in _card_articles(panel) if bid == block_id)
            toolbar = _toolbar_html(article)
            update_tag = _update_button_tag(toolbar)
            self.assertRegex(
                update_tag,
                r"\bdisabled\b",
                msg=f"ADR-0009 S2 Empty: {block_id} Update disabled without last-generated",
            )
            generate = re.search(
                r"<button\b[^>]*>\s*Generate\s*</button>",
                toolbar,
                flags=re.I,
            )
            self.assertIsNotNone(generate, msg=f"ADR-0009 S2 Empty: {block_id} Generate present")
            self.assertNotRegex(
                generate.group(0),
                r"\bdisabled\b",
                msg=f"ADR-0009 S2 Empty: {block_id} Generate remains available",
            )
            self.assertTrue(
                _hint_on_update_control(update_tag, toolbar),
                msg=(
                    f"ADR-0009 S2 Empty: {block_id} “{UPDATE_HINT}” only as hint on "
                    "disabled Update (title, tooltip, or accessible description)"
                ),
            )
            ordinary = _ordinary_row_text_before_status(toolbar)
            self.assertNotIn(
                UPDATE_HINT,
                ordinary,
                msg=(
                    f"ADR-0009 S2 Empty: {block_id} gate string must not be ordinary "
                    "visible button-row text that shifts the controls"
                ),
            )

    def test_adr0009_s2_success_gate_absent_when_last_generated(self):
        """ADR-0009 S2 Success: has last-generated → Update enabled; gate string absent from Update and row."""
        profile = self._profile("da")
        bp = _bootstrap()
        day = date(2026, 3, 1)
        for block_id in (SI_BLOCK, "reflection", "voice:en"):
            bp.set_last_generated_day(block_id, profile, day)
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        for block_id in (SI_BLOCK, "reflection", "voice:en"):
            article = next(a for bid, a in _card_articles(panel) if bid == block_id)
            toolbar = _toolbar_html(article)
            update_tag = _update_button_tag(toolbar)
            self.assertNotRegex(
                update_tag,
                r"\bdisabled\b",
                msg=f"ADR-0009 S2 Success: {block_id} Update enabled with last-generated",
            )
            self.assertFalse(
                _hint_on_update_control(update_tag, toolbar),
                msg=(
                    f"ADR-0009 S2 Success: {block_id} “{UPDATE_HINT}” absent from Update "
                    "title, tooltip, and accessible description"
                ),
            )
            ordinary = _ordinary_row_text_before_status(toolbar)
            self.assertNotIn(
                UPDATE_HINT,
                ordinary,
                msg=(
                    f"ADR-0009 S2 Success: {block_id} gate string must not be ordinary "
                    "visible button-row text"
                ),
            )

    def test_adr0009_s2_failure_gate_hint_and_status_after_copy(self):
        """ADR-0009 S2 Failure: gate hint on Update; status after Copy; Generate available except prepare-in-flight (both disabled)."""
        profile = self._profile("da")
        html = _render_portrait_page(self.tmpdir, profile)
        panel = _portrait_panel(html)
        for block_id, article in _card_articles(panel):
            toolbar = _toolbar_html(article)
            update_tag = _update_button_tag(toolbar)
            self.assertRegex(
                update_tag,
                r"\bdisabled\b",
                msg=f"ADR-0009 S2 Failure: {block_id} Update stays disabled without last-generated",
            )
            generate = re.search(
                r"<button\b[^>]*>\s*Generate\s*</button>",
                toolbar,
                flags=re.I,
            )
            self.assertIsNotNone(generate)
            # Idle / not prepare-in-flight: Generate remains available to invoke.
            self.assertNotRegex(
                generate.group(0),
                r"\bdisabled\b",
                msg=(
                    f"ADR-0009 S2 Failure: {block_id} Generate remains available to invoke "
                    "when prepare is not in flight"
                ),
            )
            # Then: status text only in shared area after Copy (not missing, not elsewhere).
            _assert_status_text_only_after_copy(
                self,
                html,
                toolbar,
                msg=(
                    f"ADR-0009 S2 Failure: {block_id} status text appears only in "
                    "the shared area after Copy"
                ),
            )
            self.assertTrue(
                _hint_on_update_control(update_tag, toolbar),
                msg=(
                    f"ADR-0009 S2 Failure: {block_id} “{UPDATE_HINT}” only as hint on Update"
                ),
            )
            ordinary = _ordinary_row_text_before_status(toolbar)
            self.assertNotIn(
                UPDATE_HINT,
                ordinary,
                msg=(
                    f"ADR-0009 S2 Failure: {block_id} gate string must not be ordinary "
                    "visible row text"
                ),
            )
            _assert_ltr_generate_update_save_copy(
                self,
                toolbar,
                msg=(
                    f"ADR-0009 S2 Failure: {block_id} Generate→Update→Save→Copy consecutive "
                    "with status only after Copy"
                ),
            )
        # Except while prepare is in flight: both Generate and Update disabled; no alert.
        _assert_js_prepare_in_flight_disables_generate_and_update(
            self,
            html,
            msg="ADR-0009 S2 Failure",
        )


if __name__ == "__main__":
    unittest.main()
