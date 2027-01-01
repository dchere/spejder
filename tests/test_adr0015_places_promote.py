"""ADR-0015 use-case tests: Places Promote bonus, Touched, auto-Promote (S2)."""

from __future__ import annotations

import tempfile
import unittest

from spejder.db import (
    set_job_applied,
    set_job_interview_stopped,
    set_job_on_interview,
)
from spejder.tests.adr0015_places_support import (
    company_promote_bonus,
    flag,
    get_promoted_place_keys,
    has_flag,
    insert_job,
    make_score_profile,
    open_temp_db,
    place_flags,
    place_id,
    read_template,
    score_jobs,
    set_promote,
)
from spejder.tests.test_dashboard_templates import _extract_js_function_body


class Adr0015S2PlacesPromoteTest(unittest.TestCase):
    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = open_temp_db(self._tmpdir.name)

    def tearDown(self):
        self._tmpdir.cleanup()

    def test_adr0015_s2_success_manual_promote_sets_touched_and_bonus(self):
        """ADR-0015 S2 Success (manual): Promote off, untouched → on + Touched + bonus.

        Then: Promote on; Touched on; membership jobs get the same numeric promote
        bonus companies get on next score/rescore.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s2-manual", place="Odense"
        )
        pid = place_id(self.db_path, "Odense")
        flags0 = place_flags(self.db_path, pid)
        self.assertFalse(has_flag(flags0, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags0, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

        set_promote(self.db_path, pid, True, touch=True)
        flags = place_flags(self.db_path, pid)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

        profile = make_score_profile(bonus=0.75)
        score_jobs(self.db_path, profile)
        from spejder.tests.adr0015_places_support import job_pipeline_state

        state = job_pipeline_state(self.db_path, job_id)
        self.assertEqual(
            state["relevance_score"],
            company_promote_bonus(profile),
            msg=(
                "ADR-0015 S2 Success (manual): membership must get the same "
                "numeric promote bonus companies get"
            ),
        )

    def test_adr0015_s2_success_auto_apply_or_interview_promotes_untouched(self):
        """ADR-0015 S2 Success (auto): Apply/Interview turns Promote on, Touched off.

        Then: Promote on; Touched stays off; membership jobs get that same bonus
        on next score/rescore.
        """
        apply_id = insert_job(
            self.db_path, "https://example.com/s2-auto-a", place="AutoPlace"
        )
        sibling_id = insert_job(
            self.db_path,
            "https://example.com/s2-auto-b",
            place="AutoPlace",
            title="Sibling",
        )
        self.assertTrue(set_job_applied(self.db_path, apply_id, True))
        pid = place_id(self.db_path, "AutoPlace")
        flags = place_flags(self.db_path, pid)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

        # Interview path also auto-promotes when untouched.
        set_promote(self.db_path, pid, False, touch=False)
        from spejder.db.connection import _connect

        conn = _connect(self.db_path)
        try:
            cur = conn.cursor()
            cur.execute("UPDATE places SET flags=0 WHERE id=?", (pid,))
            conn.commit()
        finally:
            conn.close()
        self.assertTrue(set_job_on_interview(self.db_path, apply_id, True))
        flags_i = place_flags(self.db_path, pid)
        self.assertTrue(has_flag(flags_i, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags_i, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

        profile = make_score_profile(bonus=0.75)
        score_jobs(self.db_path, profile)
        from spejder.tests.adr0015_places_support import job_pipeline_state

        self.assertEqual(
            job_pipeline_state(self.db_path, sibling_id)["relevance_score"],
            company_promote_bonus(profile),
        )

    def test_adr0015_s2_unapply_idle_clear_untouched(self):
        """ADR-0015 S2 (Unapply idle clear): untouched idle clear turns Promote off.

        Then: Promote turns off; Touched stays off.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s2-unapply", place="IdlePlace"
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        pid = place_id(self.db_path, "IdlePlace")
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE"))
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, False))
        flags = place_flags(self.db_path, pid)
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s2_unapply_touched_keeps_promote(self):
        """ADR-0015 S2 (Unapply Touched keeps): Touched Promote survives idle Unapply.

        Then: Promote stays on; Touched stays on.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s2-kept", place="KeptPlace"
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        pid = place_id(self.db_path, "KeptPlace")
        set_promote(self.db_path, pid, True, touch=True)
        self.assertTrue(set_job_applied(self.db_path, job_id, False))
        flags = place_flags(self.db_path, pid)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))

    def test_adr0015_s2_stop_ask_does_not_silently_clear(self):
        """ADR-0015 S2 (Stop ask): Stop does not silently auto-clear Promote.

        Then: Promote is not silently auto-cleared; the operator is asked whether
        to keep promoting (same Companies Stop ask).
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s2-stop", place="StopPlace"
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        pid = place_id(self.db_path, "StopPlace")
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE"))
        )
        self.assertTrue(set_job_interview_stopped(self.db_path, job_id, True))
        flags = place_flags(self.db_path, pid)
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 (Stop ask): Promote must not silently auto-clear on Stop",
        )

        body = _extract_js_function_body(
            read_template("partials/dashboard_card_actions.js"),
            "setInterviewStopped",
        )
        self.assertIn(
            "/api/place/promote-status",
            body,
            msg="ADR-0015 S2 (Stop ask): Stop must ask via place promote-status",
        )
        self.assertRegex(
            body,
            r"(?i)keep promoting this place",
            msg="ADR-0015 S2 (Stop ask): operator is asked whether to keep promoting",
        )

    def test_adr0015_s2_stop_keep_leaves_promote_and_touched(self):
        """ADR-0015 S2 (Stop keep): keep promoting → Promote on, Touched on.

        Then: Promote stays on; Touched is on.
        """
        from spejder.tests.adr0015_places_support import (
            apply_place_stop_promote_choice,
        )

        job_id = insert_job(
            self.db_path, "https://example.com/s2-keep", place="KeepStop"
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        pid = place_id(self.db_path, "KeepStop")
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE"))
        )
        # Stop ask is showing: Stop does not silently clear Promote.
        self.assertTrue(set_job_interview_stopped(self.db_path, job_id, True))
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 (Stop keep) Given: Promote still on when Stop ask shows",
        )
        # When: operator chooses keep promoting (Stop-keep path, not set_promote).
        apply_place_stop_promote_choice(self.db_path, job_id, keep=True)
        flags = place_flags(self.db_path, pid)
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 (Stop keep): Promote stays on",
        )
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
            msg="ADR-0015 S2 (Stop keep): Touched is on",
        )

    def test_adr0015_s2_stop_discard_clears_promote_marks_touched(self):
        """ADR-0015 S2 (Stop discard): not keeping → Promote off, Touched on.

        Then: Promote turns off; Touched is on.
        """
        from spejder.tests.adr0015_places_support import (
            apply_place_stop_promote_choice,
        )

        job_id = insert_job(
            self.db_path, "https://example.com/s2-discard", place="DiscardStop"
        )
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        pid = place_id(self.db_path, "DiscardStop")
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE"))
        )
        self.assertTrue(set_job_interview_stopped(self.db_path, job_id, True))
        self.assertTrue(
            has_flag(place_flags(self.db_path, pid), flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 (Stop discard) Given: Promote still on when Stop ask shows",
        )
        # When: operator chooses not to keep promoting (Stop-discard path).
        apply_place_stop_promote_choice(self.db_path, job_id, keep=False)
        flags = place_flags(self.db_path, pid)
        self.assertFalse(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 (Stop discard): Promote turns off",
        )
        self.assertTrue(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")),
            msg="ADR-0015 S2 (Stop discard): Touched is on",
        )

    def test_adr0015_s2_promote_under_avoid_grants_bonus(self):
        """ADR-0015 S2 (Promote under Avoid): Promote usable while Avoid stays on.

        Then: Promote on; Touched on; Avoid stays on; membership jobs get the same
        numeric promote bonus companies get on next score/rescore.
        """
        from spejder.tests.adr0015_places_support import (
            job_pipeline_state,
            set_avoid,
        )

        job_id = insert_job(
            self.db_path, "https://example.com/s2-under-avoid", place="AvoidPromo"
        )
        pid = place_id(self.db_path, "AvoidPromo")
        set_avoid(self.db_path, pid, True, bulk=False)
        set_promote(self.db_path, pid, True, touch=True)
        flags = place_flags(self.db_path, pid)
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_AVOID")))

        profile = make_score_profile(bonus=0.75)
        score_jobs(self.db_path, profile)
        self.assertEqual(
            job_pipeline_state(self.db_path, job_id)["relevance_score"],
            company_promote_bonus(profile),
        )

    def test_adr0015_s2_failure_touched_off_blocks_auto_promote(self):
        """ADR-0015 S2 Failure that matters: Touched Promote-off beats auto-Promote.

        Then: Promote stays off; untouched auto-Promote does not turn it back on;
        no promote bonus applies for that place.
        """
        job_id = insert_job(
            self.db_path, "https://example.com/s2-block", place="BlockedPlace"
        )
        sibling_id = insert_job(
            self.db_path,
            "https://example.com/s2-block-sib",
            place="BlockedPlace",
            title="Sib",
        )
        pid = place_id(self.db_path, "BlockedPlace")
        set_promote(self.db_path, pid, False, touch=True)
        self.assertTrue(set_job_applied(self.db_path, job_id, True))
        flags = place_flags(self.db_path, pid)
        self.assertFalse(has_flag(flags, flag("PLACE_FLAG_PROMOTE")))
        self.assertTrue(has_flag(flags, flag("PLACE_FLAG_PROMOTE_TOUCHED")))
        self.assertEqual(get_promoted_place_keys(self.db_path), set())

        profile = make_score_profile(bonus=0.75)
        score_jobs(self.db_path, profile)
        from spejder.tests.adr0015_places_support import job_pipeline_state

        self.assertEqual(
            job_pipeline_state(self.db_path, sibling_id)["relevance_score"],
            0.0,
            msg="ADR-0015 S2 Failure: no promote bonus for Touched Promote-off place",
        )

    def test_adr0015_s2_conflict_unknown_promote_stays_off_no_bonus(self):
        """ADR-0015 S2 Conflict (unknown): Promote on unknown stays off.

        Then: Promote on unknown stays off; no promote bonus applies for unknown.
        """
        job_id = insert_job(
            self.db_path,
            "https://example.com/s2-unk",
            place="unknown",
            title="Unknown membership",
        )
        pid = place_id(self.db_path, "unknown")
        set_promote(self.db_path, pid, True, touch=True)
        flags = place_flags(self.db_path, pid)
        self.assertFalse(
            has_flag(flags, flag("PLACE_FLAG_PROMOTE")),
            msg="ADR-0015 S2 Conflict (unknown): Promote on unknown stays off after operator Promote",
        )

        apply_id = insert_job(
            self.db_path,
            "https://example.com/s2-unk-apply",
            place="unknown",
            title="Unknown apply",
        )
        self.assertTrue(set_job_applied(self.db_path, apply_id, True))
        flags_apply = place_flags(self.db_path, pid)
        self.assertFalse(
            has_flag(flags_apply, flag("PLACE_FLAG_PROMOTE")),
            msg=(
                "ADR-0015 S2 Conflict (unknown): Promote on unknown stays off "
                "after membership Apply"
            ),
        )

        interview_id = insert_job(
            self.db_path,
            "https://example.com/s2-unk-int",
            place="unknown",
            title="Unknown interview",
        )
        self.assertTrue(set_job_applied(self.db_path, interview_id, True))
        self.assertTrue(set_job_on_interview(self.db_path, interview_id, True))
        flags_int = place_flags(self.db_path, pid)
        self.assertFalse(
            has_flag(flags_int, flag("PLACE_FLAG_PROMOTE")),
            msg=(
                "ADR-0015 S2 Conflict (unknown): Promote on unknown stays off "
                "after membership Interview"
            ),
        )
        self.assertEqual(
            get_promoted_place_keys(self.db_path),
            set(),
            msg="ADR-0015 S2 Conflict (unknown): unknown is never a promoted place key",
        )

        profile = make_score_profile(bonus=0.75)
        score_jobs(self.db_path, profile)
        from spejder.tests.adr0015_places_support import job_pipeline_state

        self.assertEqual(
            job_pipeline_state(self.db_path, job_id)["relevance_score"],
            0.0,
            msg="ADR-0015 S2 Conflict (unknown): no promote bonus applies for unknown",
        )


if __name__ == "__main__":
    unittest.main()
